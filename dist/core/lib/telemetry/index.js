import { createHash } from 'node:crypto';
// ════════════════════════════════════════════════════════════════════════════
// Default sinks
// ════════════════════════════════════════════════════════════════════════════
/** Emits `k_<12 hex of sha256>`; stable (correlatable in logs) but irreversible. */
export class HashKeyRedactor {
    redact(key) {
        return `k_${createHash('sha256').update(key).digest('hex').slice(0, 12)}`;
    }
}
/** Metrics sink that drops everything (used until a real exporter is configured). */
export class NoopMetrics {
    counter() { }
    histogram() { }
    gauge() { }
}
class NoopSpan {
    setAttributes() { }
    recordError() { }
    end() { }
}
/** Tracer that creates inert spans. */
export class NoopTracer {
    startSpan() {
        return new NoopSpan();
    }
}
/**
 * In-process event bus. Delivery is asynchronous (one microtask per burst), listener failures are
 * isolated, and the queue is bounded (oldest events dropped) so slow listeners can't cause OOM.
 */
export class CacheEventBus {
    static MAX_QUEUE = 10000;
    subs = new Set();
    queue = [];
    scheduled = false;
    emit(event) {
        if (this.subs.size === 0)
            return;
        if (this.queue.length >= CacheEventBus.MAX_QUEUE)
            this.queue.shift();
        this.queue.push(event);
        if (!this.scheduled) {
            this.scheduled = true;
            queueMicrotask(() => this.flush());
        }
    }
    on(listener, filter) {
        const sub = { fn: listener, ...(filter?.types ? { types: new Set(filter.types) } : {}) };
        this.subs.add(sub);
        return () => void this.subs.delete(sub);
    }
    flush() {
        this.scheduled = false;
        const batch = this.queue;
        this.queue = [];
        for (const event of batch) {
            for (const s of this.subs) {
                if (s.types && !s.types.has(event.type))
                    continue;
                try {
                    s.fn(event);
                }
                catch {
                    /* listener faults must never affect the cache */
                }
            }
        }
    }
}
const COUNTERS = [
    'hits', 'staleHits', 'misses', 'negativeHits', 'errors', 'sets',
    'deletes', 'evictions', 'fetches', 'coalesced', 'fallbacks',
];
class Bucket {
    static RESERVOIR = 1024;
    counts = Object.fromEntries(COUNTERS.map((c) => [c, 0]));
    samples = [];
    cursor = 0;
    add(counter, n) {
        this.counts[counter] += n;
    }
    observe(ms) {
        if (this.samples.length < Bucket.RESERVOIR)
            this.samples.push(ms);
        else {
            this.samples[this.cursor] = ms;
            this.cursor = (this.cursor + 1) % Bucket.RESERVOIR;
        }
    }
    toStat() {
        const { hits, staleHits, misses, negativeHits } = this.counts;
        const lookups = hits + staleHits + misses + negativeHits;
        const sorted = [...this.samples].sort((a, b) => a - b);
        const q = (p) => sorted.length === 0 ? 0 : sorted[Math.min(sorted.length - 1, Math.floor(p * sorted.length))];
        return {
            ...this.counts,
            hitRatio: lookups === 0 ? 0 : (hits + staleHits) / lookups,
            latencyMs: { p50: q(0.5), p95: q(0.95), p99: q(0.99) },
        };
    }
}
/** Rolling in-process aggregates (since start or last `reset()`), bucketed by namespace and tier. */
export class DefaultStatsAggregator {
    total = new Bucket();
    byNamespace = new Map();
    byTier = new Map();
    from = Date.now();
    /** Increments `counter` for the total and (when given) namespace / tier buckets. */
    record(counter, namespace, tier, n = 1) {
        this.total.add(counter, n);
        if (namespace)
            this.bucket(this.byNamespace, namespace).add(counter, n);
        if (tier)
            this.bucket(this.byTier, tier).add(counter, n);
    }
    /** Adds a latency sample (ms). */
    observeLatency(ms, namespace, tier) {
        this.total.observe(ms);
        if (namespace)
            this.bucket(this.byNamespace, namespace).observe(ms);
        if (tier)
            this.bucket(this.byTier, tier).observe(ms);
    }
    snapshot() {
        const toRecord = (m) => Object.fromEntries([...m].map(([k, b]) => [k, b.toStat()]));
        return {
            window: { from: this.from, to: Date.now() },
            total: this.total.toStat(),
            byNamespace: toRecord(this.byNamespace),
            byTier: toRecord(this.byTier),
            circuits: [],
            singleFlightInFlight: 0,
        };
    }
    reset() {
        this.total = new Bucket();
        this.byNamespace = new Map();
        this.byTier = new Map();
        this.from = Date.now();
    }
    bucket(map, key) {
        let b = map.get(key);
        if (!b)
            map.set(key, (b = new Bucket()));
        return b;
    }
}
/** Builds a complete telemetry bundle; any supplied member replaces the default. */
export function createDefaultTelemetry(overrides) {
    return {
        metrics: overrides?.metrics ?? new NoopMetrics(),
        tracer: overrides?.tracer ?? new NoopTracer(),
        events: overrides?.events ?? new CacheEventBus(),
        stats: overrides?.stats ?? new DefaultStatsAggregator(),
        redactor: overrides?.redactor ?? new HashKeyRedactor(),
    };
}
/**
 * Single funnel for metrics + events + stats + spans. Contract: **never throws and never blocks** —
 * a broken exporter must not break caching. Raw keys never leave this class (always redacted).
 */
export class Instrumentation {
    t;
    clock;
    constructor(t, clock) {
        this.t = t;
        this.clock = clock;
    }
    /** Redacts a key for logs/events/errors. */
    redact(key) {
        return this.safe(() => this.t.redactor.redact(key), 'k_redacted');
    }
    /** Starts a span (inert on failure). */
    span(name, parent, attributes) {
        return this.safe(() => this.t.tracer.startSpan(name, parent, attributes), new NoopSpan());
    }
    gauge(name, observe, attributes) {
        this.safe(() => this.t.metrics.gauge(name, observe, attributes), undefined);
    }
    event(e) {
        this.safe(() => this.t.events.emit(e), undefined);
    }
    /** `cache.requests` + hit/miss event + stats for one lookup. */
    lookup(op, namespace, result, key, tier) {
        this.count('cache.requests', 1, { op, result, namespace, ...(tier ? { tier } : {}) });
        const counter = { hit: 'hits', stale: 'staleHits', miss: 'misses', negative: 'negativeHits', error: 'errors' }[result];
        this.stat(counter, namespace, tier);
        if (result === 'error')
            return;
        const type = { hit: 'hit', stale: 'stale-served', miss: 'miss', negative: 'negative-hit' }[result];
        this.event({ type, namespace, redactedKey: this.redact(key), ...(tier ? { tier } : {}) });
    }
    /** Wall-clock duration of a public operation. */
    duration(op, namespace, ms, result) {
        this.observe('cache.operation.duration', ms, { op, namespace, result });
        this.safe(() => {
            const s = this.t.stats;
            if (s instanceof DefaultStatsAggregator)
                s.observeLatency(ms, namespace);
        }, undefined);
    }
    stored(namespace, key, bytes) {
        this.observe('cache.entry.bytes', bytes, { namespace });
        this.stat('sets', namespace);
        this.event({ type: 'set', namespace, redactedKey: this.redact(key), bytes });
    }
    deleted(namespace, keys) {
        for (const k of keys)
            this.event({ type: 'delete', namespace, redactedKey: this.redact(k) });
        this.stat('deletes', namespace, undefined, keys.length);
    }
    fetchPhase(origin, key, phase, leader) {
        this.event({ type: phase === 'start' ? 'fetch-start' : 'fetch-success', origin, redactedKey: this.redact(key), leader });
        if (phase === 'start')
            this.stat('fetches');
    }
    fetchDuration(origin, ms, result) {
        this.observe('cache.fetch.duration', ms, { origin, result });
    }
    fetchFailed(origin, error) {
        this.event({ type: 'fetch-failed', origin, error });
    }
    fetchAborted(origin, reason) {
        this.count('cache.fetch.aborted', 1, { reason, origin });
        this.event({ type: 'fetch-aborted', origin, reason });
    }
    coalesced(key) {
        this.count('cache.fetch.coalesced', 1);
        this.stat('coalesced');
        this.event({ type: 'coalesced', redactedKey: this.redact(key), waiters: 1 });
    }
    fallback(strategy, cause) {
        this.count('cache.fallback.used', 1, { strategy });
        this.stat('fallbacks');
        this.event({ type: 'fallback-used', strategy, cause });
    }
    poison(namespace, key, reason, integrity) {
        this.count('cache.integrity.failures', 1, { namespace, reason });
        this.event({ type: integrity ? 'integrity-violation' : 'poison-quarantined', namespace, redactedKey: this.redact(key), reason });
    }
    hookError(hookId, error) {
        this.event({ type: 'hook-error', hookId, error });
    }
    adapterError(adapterId, error) {
        if (error.code === 'CIRCUIT_OPEN')
            this.count('cache.breaker.rejected', 1, { breaker: adapterId });
        this.event({ type: 'adapter-error', adapterId, error });
    }
    invalidation(direction, kind) {
        this.count('cache.invalidations', 1, { kind, direction });
        this.event({ type: 'invalidation', direction, target: kind });
    }
    engineState(from, to) {
        this.event({ type: 'engine-state', from, to });
    }
    count(name, value, attributes) {
        this.safe(() => this.t.metrics.counter(name, value, attributes), undefined);
    }
    observe(name, value, attributes) {
        this.safe(() => this.t.metrics.histogram(name, value, attributes), undefined);
    }
    /** Monotonic ms (for durations). */
    now() {
        return this.clock.monotonic();
    }
    stat(counter, namespace, tier, n = 1) {
        this.safe(() => {
            const s = this.t.stats;
            if (s instanceof DefaultStatsAggregator)
                s.record(counter, namespace, tier, n);
        }, undefined);
    }
    safe(fn, fallback) {
        try {
            return fn();
        }
        catch {
            return fallback;
        }
    }
}
// ════════════════════════════════════════════════════════════════════════════
// Breaker registry decorator
// ════════════════════════════════════════════════════════════════════════════
/**
 * Wraps a breaker registry so every breaker, on first use, publishes `breaker-transition` events
 * and a `cache.breaker.state` gauge (0 closed · 1 half-open · 2 open).
 */
export class InstrumentedBreakerRegistry {
    inner;
    obs;
    seen = new Set();
    constructor(inner, obs) {
        this.inner = inner;
        this.obs = obs;
    }
    get(name, config) {
        const breaker = this.inner.get(name, config);
        if (!this.seen.has(name)) {
            this.seen.add(name);
            breaker.onStateChange((from, to) => this.obs.event({ type: 'breaker-transition', breaker: name, from, to }));
            this.obs.gauge('cache.breaker.state', () => ({ closed: 0, 'half-open': 1, open: 2 })[breaker.state], { breaker: name });
        }
        return breaker;
    }
    all() {
        return this.inner.all();
    }
}
