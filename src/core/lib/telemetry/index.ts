import { createHash } from 'node:crypto';
import type {
    CacheEvent,
    CacheKey,
    CacheMetricName,
    CacheStatsSnapshot,
    CircuitBreakerConfig,
    CircuitSnapshot,
    EngineState,
    FallbackStrategy,
    IBreakerRegistry,
    ICacheEventBus,
    ICacheStatsAggregator,
    ICacheTelemetry,
    ICircuitBreaker,
    IClock,
    IKeyRedactor,
    IMetricsRecorder,
    InvalidationTarget,
    ISpan,
    ITracer,
    MetricAttributes,
    StatBucket,
    TraceContext,
    Unsubscribe,
} from './../../../types';
import type { CacheError } from './../error';

// ════════════════════════════════════════════════════════════════════════════
// Default sinks
// ════════════════════════════════════════════════════════════════════════════

/** Emits `k_<12 hex of sha256>`; stable (correlatable in logs) but irreversible. */
export class HashKeyRedactor implements IKeyRedactor {
  public redact(key: string): string {
    return `k_${createHash('sha256').update(key).digest('hex').slice(0, 12)}`;
  }
}

/** Metrics sink that drops everything (used until a real exporter is configured). */
export class NoopMetrics implements IMetricsRecorder {
  public counter(): void {}
  public histogram(): void {}
  public gauge(): void {}
}

class NoopSpan implements ISpan {
  public setAttributes(): void {}
  public recordError(): void {}
  public end(): void {}
}

/** Tracer that creates inert spans. */
export class NoopTracer implements ITracer {
  public startSpan(): ISpan {
    return new NoopSpan();
  }
}

interface Subscription {
  readonly fn: (e: CacheEvent) => void;
  readonly types?: ReadonlySet<CacheEvent['type']>;
}

/**
 * In-process event bus. Delivery is asynchronous (one microtask per burst), listener failures are
 * isolated, and the queue is bounded (oldest events dropped) so slow listeners can't cause OOM.
 */
export class CacheEventBus implements ICacheEventBus {
  private static readonly MAX_QUEUE = 10_000;
  private readonly subs = new Set<Subscription>();
  private queue: CacheEvent[] = [];
  private scheduled = false;

  public emit(event: CacheEvent): void {
    if (this.subs.size === 0) return;
    if (this.queue.length >= CacheEventBus.MAX_QUEUE) this.queue.shift();
    this.queue.push(event);
    if (!this.scheduled) {
      this.scheduled = true;
      queueMicrotask(() => this.flush());
    }
  }

  public on(listener: (e: CacheEvent) => void, filter?: { readonly types?: readonly CacheEvent['type'][] }): Unsubscribe {
    const sub: Subscription = { fn: listener, ...(filter?.types ? { types: new Set(filter.types) } : {}) };
    this.subs.add(sub);
    return () => void this.subs.delete(sub);
  }

  private flush(): void {
    this.scheduled = false;
    const batch = this.queue;
    this.queue = [];
    for (const event of batch) {
      for (const s of this.subs) {
        if (s.types && !s.types.has(event.type)) continue;
        try {
          s.fn(event);
        } catch {
          /* listener faults must never affect the cache */
        }
      }
    }
  }
}

type CounterName =
  | 'hits' | 'staleHits' | 'misses' | 'negativeHits' | 'errors' | 'sets'
  | 'deletes' | 'evictions' | 'fetches' | 'coalesced' | 'fallbacks';

const COUNTERS: readonly CounterName[] = [
  'hits', 'staleHits', 'misses', 'negativeHits', 'errors', 'sets',
  'deletes', 'evictions', 'fetches', 'coalesced', 'fallbacks',
];

class Bucket {
  private static readonly RESERVOIR = 1024;
  private readonly counts = Object.fromEntries(COUNTERS.map((c) => [c, 0])) as Record<CounterName, number>;
  private readonly samples: number[] = [];
  private cursor = 0;

  public add(counter: CounterName, n: number): void {
    this.counts[counter] += n;
  }

  public observe(ms: number): void {
    if (this.samples.length < Bucket.RESERVOIR) this.samples.push(ms);
    else {
      this.samples[this.cursor] = ms;
      this.cursor = (this.cursor + 1) % Bucket.RESERVOIR;
    }
  }

  public toStat(): StatBucket {
    const { hits, staleHits, misses, negativeHits } = this.counts;
    const lookups = hits + staleHits + misses + negativeHits;
    const sorted = [...this.samples].sort((a, b) => a - b);
    const q = (p: number): number =>
      sorted.length === 0 ? 0 : sorted[Math.min(sorted.length - 1, Math.floor(p * sorted.length))]!;
    return {
      ...this.counts,
      hitRatio: lookups === 0 ? 0 : (hits + staleHits) / lookups,
      latencyMs: { p50: q(0.5), p95: q(0.95), p99: q(0.99) },
    };
  }
}

/** Rolling in-process aggregates (since start or last `reset()`), bucketed by namespace and tier. */
export class DefaultStatsAggregator implements ICacheStatsAggregator {
  private total = new Bucket();
  private byNamespace = new Map<string, Bucket>();
  private byTier = new Map<string, Bucket>();
  private from = Date.now();

  /** Increments `counter` for the total and (when given) namespace / tier buckets. */
  public record(counter: CounterName, namespace?: string, tier?: string, n = 1): void {
    this.total.add(counter, n);
    if (namespace) this.bucket(this.byNamespace, namespace).add(counter, n);
    if (tier) this.bucket(this.byTier, tier).add(counter, n);
  }

  /** Adds a latency sample (ms). */
  public observeLatency(ms: number, namespace?: string, tier?: string): void {
    this.total.observe(ms);
    if (namespace) this.bucket(this.byNamespace, namespace).observe(ms);
    if (tier) this.bucket(this.byTier, tier).observe(ms);
  }

  public snapshot(): CacheStatsSnapshot {
    const toRecord = (m: Map<string, Bucket>): Record<string, StatBucket> =>
      Object.fromEntries([...m].map(([k, b]) => [k, b.toStat()]));
    return {
      window: { from: this.from, to: Date.now() },
      total: this.total.toStat(),
      byNamespace: toRecord(this.byNamespace),
      byTier: toRecord(this.byTier),
      circuits: [],
      singleFlightInFlight: 0,
    };
  }

  public reset(): void {
    this.total = new Bucket();
    this.byNamespace = new Map();
    this.byTier = new Map();
    this.from = Date.now();
  }

  private bucket(map: Map<string, Bucket>, key: string): Bucket {
    let b = map.get(key);
    if (!b) map.set(key, (b = new Bucket()));
    return b;
  }
}

/** Builds a complete telemetry bundle; any supplied member replaces the default. */
export function createDefaultTelemetry(overrides?: Partial<ICacheTelemetry>): ICacheTelemetry {
  return {
    metrics: overrides?.metrics ?? new NoopMetrics(),
    tracer: overrides?.tracer ?? new NoopTracer(),
    events: overrides?.events ?? new CacheEventBus(),
    stats: overrides?.stats ?? new DefaultStatsAggregator(),
    redactor: overrides?.redactor ?? new HashKeyRedactor(),
  };
}

// ════════════════════════════════════════════════════════════════════════════
// Instrumentation facade (the only thing the engine/handles talk to)
// ════════════════════════════════════════════════════════════════════════════

export type LookupResult = 'hit' | 'stale' | 'miss' | 'negative' | 'error';

/**
 * Single funnel for metrics + events + stats + spans. Contract: **never throws and never blocks** —
 * a broken exporter must not break caching. Raw keys never leave this class (always redacted).
 */
export class Instrumentation {
  constructor(
    private readonly t: ICacheTelemetry,
    private readonly clock: IClock,
  ) {}

  /** Redacts a key for logs/events/errors. */
  public redact(key: CacheKey | string): string {
    return this.safe(() => this.t.redactor.redact(key), 'k_redacted');
  }

  /** Starts a span (inert on failure). */
  public span(name: string, parent: TraceContext | undefined, attributes?: MetricAttributes): ISpan {
    return this.safe(() => this.t.tracer.startSpan(name, parent, attributes), new NoopSpan());
  }

  public gauge(name: CacheMetricName, observe: () => number, attributes?: MetricAttributes): void {
    this.safe(() => this.t.metrics.gauge(name, observe, attributes), undefined);
  }

  public event(e: CacheEvent): void {
    this.safe(() => this.t.events.emit(e), undefined);
  }

  /** `cache.requests` + hit/miss event + stats for one lookup. */
  public lookup(op: string, namespace: string, result: LookupResult, key: CacheKey, tier?: string): void {
    this.count('cache.requests', 1, { op, result, namespace, ...(tier ? { tier } : {}) });
    const counter = ({ hit: 'hits', stale: 'staleHits', miss: 'misses', negative: 'negativeHits', error: 'errors' } as const)[result];
    this.stat(counter, namespace, tier);
    if (result === 'error') return;
    const type = ({ hit: 'hit', stale: 'stale-served', miss: 'miss', negative: 'negative-hit' } as const)[result];
    this.event({ type, namespace, redactedKey: this.redact(key), ...(tier ? { tier } : {}) });
  }

  /** Wall-clock duration of a public operation. */
  public duration(op: string, namespace: string, ms: number, result: 'ok' | 'error'): void {
    this.observe('cache.operation.duration', ms, { op, namespace, result });
    this.safe(() => {
      const s = this.t.stats;
      if (s instanceof DefaultStatsAggregator) s.observeLatency(ms, namespace);
    }, undefined);
  }

  public stored(namespace: string, key: CacheKey, bytes: number): void {
    this.observe('cache.entry.bytes', bytes, { namespace });
    this.stat('sets', namespace);
    this.event({ type: 'set', namespace, redactedKey: this.redact(key), bytes });
  }

  public deleted(namespace: string, keys: readonly CacheKey[]): void {
    for (const k of keys) this.event({ type: 'delete', namespace, redactedKey: this.redact(k) });
    this.stat('deletes', namespace, undefined, keys.length);
  }

  public fetchPhase(origin: string, key: CacheKey, phase: 'start' | 'success', leader: boolean): void {
    this.event({ type: phase === 'start' ? 'fetch-start' : 'fetch-success', origin, redactedKey: this.redact(key), leader });
    if (phase === 'start') this.stat('fetches');
  }

  public fetchDuration(origin: string, ms: number, result: 'success' | 'error'): void {
    this.observe('cache.fetch.duration', ms, { origin, result });
  }

  public fetchFailed(origin: string, error: CacheError): void {
    this.event({ type: 'fetch-failed', origin, error });
  }

  public fetchAborted(origin: string, reason: 'caller' | 'deadline' | 'shutdown' | 'breaker'): void {
    this.count('cache.fetch.aborted', 1, { reason, origin });
    this.event({ type: 'fetch-aborted', origin, reason });
  }

  public coalesced(key: CacheKey): void {
    this.count('cache.fetch.coalesced', 1);
    this.stat('coalesced');
    this.event({ type: 'coalesced', redactedKey: this.redact(key), waiters: 1 });
  }

  public fallback(strategy: FallbackStrategy<unknown>['kind'], cause: CacheError): void {
    this.count('cache.fallback.used', 1, { strategy });
    this.stat('fallbacks');
    this.event({ type: 'fallback-used', strategy, cause });
  }

  public poison(namespace: string, key: CacheKey, reason: string, integrity: boolean): void {
    this.count('cache.integrity.failures', 1, { namespace, reason });
    this.event({ type: integrity ? 'integrity-violation' : 'poison-quarantined', namespace, redactedKey: this.redact(key), reason });
  }

  public hookError(hookId: string, error: CacheError): void {
    this.event({ type: 'hook-error', hookId, error });
  }

  public adapterError(adapterId: string, error: CacheError): void {
    if (error.code === 'CIRCUIT_OPEN') this.count('cache.breaker.rejected', 1, { breaker: adapterId });
    this.event({ type: 'adapter-error', adapterId, error });
  }

  public invalidation(direction: 'sent' | 'received', kind: InvalidationTarget['kind']): void {
    this.count('cache.invalidations', 1, { kind, direction });
    this.event({ type: 'invalidation', direction, target: kind });
  }

  public engineState(from: EngineState, to: EngineState): void {
    this.event({ type: 'engine-state', from, to });
  }

  public count(name: CacheMetricName, value: number, attributes?: MetricAttributes): void {
    this.safe(() => this.t.metrics.counter(name, value, attributes), undefined);
  }

  public observe(name: CacheMetricName, value: number, attributes?: MetricAttributes): void {
    this.safe(() => this.t.metrics.histogram(name, value, attributes), undefined);
  }

  /** Monotonic ms (for durations). */
  public now(): number {
    return this.clock.monotonic();
  }

  private stat(counter: CounterName, namespace?: string, tier?: string, n = 1): void {
    this.safe(() => {
      const s = this.t.stats;
      if (s instanceof DefaultStatsAggregator) s.record(counter, namespace, tier, n);
    }, undefined);
  }

  private safe<R>(fn: () => R, fallback: R): R {
    try {
      return fn();
    } catch {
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
export class InstrumentedBreakerRegistry implements IBreakerRegistry {
  private readonly seen = new Set<string>();

  constructor(
    private readonly inner: IBreakerRegistry,
    private readonly obs: Instrumentation,
  ) {}

  public get(name: string, config?: Partial<CircuitBreakerConfig>): ICircuitBreaker {
    const breaker = this.inner.get(name, config);
    if (!this.seen.has(name)) {
      this.seen.add(name);
      breaker.onStateChange((from, to) => this.obs.event({ type: 'breaker-transition', breaker: name, from, to }));
      this.obs.gauge('cache.breaker.state', () => ({ closed: 0, 'half-open': 1, open: 2 })[breaker.state], { breaker: name });
    }
    return breaker;
  }

  public all(): readonly CircuitSnapshot[] {
    return this.inner.all();
  }
}
