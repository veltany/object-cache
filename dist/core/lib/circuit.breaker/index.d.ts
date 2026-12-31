import { BulkheadConfig, CircuitBreakerConfig, CircuitSnapshot, CircuitState, DurationMs, IBreakerRegistry, ICircuitBreaker, IResilienceExecutor, IRetryPolicy, OperationContext, ResilienceProfile, Unsubscribe } from "./../../../types";
/**
 * Enterprise-grade production implementation of `ICircuitBreaker`.
 *
 * Implements sliding-window failure rate tracking, slow-call monitoring,
 * state transitions (`closed` ⇄ `open` ⇄ `half-open`), jittered recovery timeouts,
 * and half-open probe concurrency controls.
 *
 * @public
 */
export declare class CircuitBreaker implements ICircuitBreaker {
    readonly name: string;
    private _state;
    private config;
    private calls;
    private openedAt?;
    private nextProbeAt?;
    private halfOpenActiveProbes;
    private halfOpenProbeSuccesses;
    private stateChangeListeners;
    constructor(name: string, config?: Partial<CircuitBreakerConfig>);
    get state(): CircuitState;
    /**
     * Executes a protected task through the circuit breaker.
     */
    execute<T>(fn: (signal: AbortSignal) => Promise<T>, ctx: OperationContext): Promise<T>;
    /**
     * Returns a point-in-time telemetry snapshot of the circuit breaker.
     */
    snapshot(): CircuitSnapshot;
    forceOpen(reason: string): void;
    reset(): void;
    onStateChange(listener: (from: CircuitState, to: CircuitState, snap: CircuitSnapshot) => void): Unsubscribe;
    private transitionTo;
    private evaluateStateTransition;
    private recordResult;
    private pruneWindow;
}
/**
 * Enterprise-grade Breaker Registry (`IBreakerRegistry`).
 *
 * Maintains independent circuit breakers per protected dependency
 * (adapters, tiers, and origins).
 *
 * @public
 */
export declare class BreakerRegistry implements IBreakerRegistry {
    private readonly breakers;
    get(name: string, config?: Partial<CircuitBreakerConfig>): ICircuitBreaker;
    all(): readonly CircuitSnapshot[];
}
/**
 * Enterprise-grade Full-Jitter Exponential Backoff Retry Policy (`IRetryPolicy`).
 *
 * @public
 */
export declare class ExponentialBackoffRetryPolicy implements IRetryPolicy {
    readonly maxAttempts: number;
    private readonly baseDelayMs;
    private readonly maxDelayMs;
    readonly budgetRatio?: number;
    constructor(options?: {
        readonly maxAttempts?: number;
        readonly baseDelayMs?: number;
        readonly maxDelayMs?: number;
        readonly budgetRatio?: number;
    });
    delayMs(attempt: number, error: unknown): DurationMs;
    isRetryable(error: unknown): boolean;
}
/**
 * Enterprise-grade Concurrency Bulkhead with queuing and backpressure.
 *
 * @public
 */
export declare class Bulkhead {
    private readonly config;
    private activeCount;
    private readonly queue;
    constructor(config: BulkheadConfig);
    enter(ctx: OperationContext): Promise<() => void>;
    private createExitToken;
    private processQueue;
    private removeQueueRequest;
}
/**
 * Enterprise-grade Resilience Executor (`IResilienceExecutor`).
 *
 * Composes per-target protection in strict order: Bulkhead → Breaker → Retry → Timeout → fn.
 * Also supports tail-latency hedging for read operations.
 *
 * @public
 */
export declare class ResilienceExecutor implements IResilienceExecutor {
    private readonly breakers;
    private readonly bulkheads;
    constructor(breakers: IBreakerRegistry);
    execute<T>(target: string, profile: ResilienceProfile, fn: (signal: AbortSignal) => Promise<T>, ctx: OperationContext): Promise<T>;
    private executeWithTimeout;
    private executeWithHedging;
}
//# sourceMappingURL=index.d.ts.map