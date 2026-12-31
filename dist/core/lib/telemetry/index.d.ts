import type { CacheEvent, CacheKey, CacheMetricName, CacheStatsSnapshot, CircuitBreakerConfig, CircuitSnapshot, EngineState, FallbackStrategy, IBreakerRegistry, ICacheEventBus, ICacheStatsAggregator, ICacheTelemetry, ICircuitBreaker, IClock, IKeyRedactor, IMetricsRecorder, InvalidationTarget, ISpan, ITracer, MetricAttributes, TraceContext, Unsubscribe } from './../../../types';
import type { CacheError } from './../error';
/** Emits `k_<12 hex of sha256>`; stable (correlatable in logs) but irreversible. */
export declare class HashKeyRedactor implements IKeyRedactor {
    redact(key: string): string;
}
/** Metrics sink that drops everything (used until a real exporter is configured). */
export declare class NoopMetrics implements IMetricsRecorder {
    counter(): void;
    histogram(): void;
    gauge(): void;
}
/** Tracer that creates inert spans. */
export declare class NoopTracer implements ITracer {
    startSpan(): ISpan;
}
/**
 * In-process event bus. Delivery is asynchronous (one microtask per burst), listener failures are
 * isolated, and the queue is bounded (oldest events dropped) so slow listeners can't cause OOM.
 */
export declare class CacheEventBus implements ICacheEventBus {
    private static readonly MAX_QUEUE;
    private readonly subs;
    private queue;
    private scheduled;
    emit(event: CacheEvent): void;
    on(listener: (e: CacheEvent) => void, filter?: {
        readonly types?: readonly CacheEvent['type'][];
    }): Unsubscribe;
    private flush;
}
type CounterName = 'hits' | 'staleHits' | 'misses' | 'negativeHits' | 'errors' | 'sets' | 'deletes' | 'evictions' | 'fetches' | 'coalesced' | 'fallbacks';
/** Rolling in-process aggregates (since start or last `reset()`), bucketed by namespace and tier. */
export declare class DefaultStatsAggregator implements ICacheStatsAggregator {
    private total;
    private byNamespace;
    private byTier;
    private from;
    /** Increments `counter` for the total and (when given) namespace / tier buckets. */
    record(counter: CounterName, namespace?: string, tier?: string, n?: number): void;
    /** Adds a latency sample (ms). */
    observeLatency(ms: number, namespace?: string, tier?: string): void;
    snapshot(): CacheStatsSnapshot;
    reset(): void;
    private bucket;
}
/** Builds a complete telemetry bundle; any supplied member replaces the default. */
export declare function createDefaultTelemetry(overrides?: Partial<ICacheTelemetry>): ICacheTelemetry;
export type LookupResult = 'hit' | 'stale' | 'miss' | 'negative' | 'error';
/**
 * Single funnel for metrics + events + stats + spans. Contract: **never throws and never blocks** —
 * a broken exporter must not break caching. Raw keys never leave this class (always redacted).
 */
export declare class Instrumentation {
    private readonly t;
    private readonly clock;
    constructor(t: ICacheTelemetry, clock: IClock);
    /** Redacts a key for logs/events/errors. */
    redact(key: CacheKey | string): string;
    /** Starts a span (inert on failure). */
    span(name: string, parent: TraceContext | undefined, attributes?: MetricAttributes): ISpan;
    gauge(name: CacheMetricName, observe: () => number, attributes?: MetricAttributes): void;
    event(e: CacheEvent): void;
    /** `cache.requests` + hit/miss event + stats for one lookup. */
    lookup(op: string, namespace: string, result: LookupResult, key: CacheKey, tier?: string): void;
    /** Wall-clock duration of a public operation. */
    duration(op: string, namespace: string, ms: number, result: 'ok' | 'error'): void;
    stored(namespace: string, key: CacheKey, bytes: number): void;
    deleted(namespace: string, keys: readonly CacheKey[]): void;
    fetchPhase(origin: string, key: CacheKey, phase: 'start' | 'success', leader: boolean): void;
    fetchDuration(origin: string, ms: number, result: 'success' | 'error'): void;
    fetchFailed(origin: string, error: CacheError): void;
    fetchAborted(origin: string, reason: 'caller' | 'deadline' | 'shutdown' | 'breaker'): void;
    coalesced(key: CacheKey): void;
    fallback(strategy: FallbackStrategy<unknown>['kind'], cause: CacheError): void;
    poison(namespace: string, key: CacheKey, reason: string, integrity: boolean): void;
    hookError(hookId: string, error: CacheError): void;
    adapterError(adapterId: string, error: CacheError): void;
    invalidation(direction: 'sent' | 'received', kind: InvalidationTarget['kind']): void;
    engineState(from: EngineState, to: EngineState): void;
    count(name: CacheMetricName, value: number, attributes?: MetricAttributes): void;
    observe(name: CacheMetricName, value: number, attributes?: MetricAttributes): void;
    /** Monotonic ms (for durations). */
    now(): number;
    private stat;
    private safe;
}
/**
 * Wraps a breaker registry so every breaker, on first use, publishes `breaker-transition` events
 * and a `cache.breaker.state` gauge (0 closed · 1 half-open · 2 open).
 */
export declare class InstrumentedBreakerRegistry implements IBreakerRegistry {
    private readonly inner;
    private readonly obs;
    private readonly seen;
    constructor(inner: IBreakerRegistry, obs: Instrumentation);
    get(name: string, config?: Partial<CircuitBreakerConfig>): ICircuitBreaker;
    all(): readonly CircuitSnapshot[];
}
export {};
//# sourceMappingURL=index.d.ts.map