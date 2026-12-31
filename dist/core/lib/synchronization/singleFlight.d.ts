import { CacheKey, ISingleFlight, OperationContext, SingleFlightResult } from "./../../../types";
/**
 * Enterprise-grade Single-Flight (Request Coalescing) implementation.
 *
 * Prevents thundering herds by ensuring that N concurrent callers requesting the same
 * cache key share a single origin execution.
 *
 * ### Abort Semantics
 * - Each waiter has its own `OperationContext` signal; aborting one waiter rejects *only that waiter*.
 * - The shared task execution is aborted only when **all** active waiters have aborted (ref-counted).
 * - The execution's own signal also fires on deadline expiration or engine shutdown.
 *
 * @public
 */
export declare class SingleFlight implements ISingleFlight {
    private readonly flights;
    /**
     * Gets the total number of keys currently in flight (telemetry gauge).
     */
    get inFlight(): number;
    /**
     * Executes a task for a given key or coalesces into an ongoing execution.
     *
     * @param key - The physical cache key being fetched.
     * @param task - The asynchronous task factory (origin fetcher).
     * @param waiter - The operation context of the current caller.
     * @returns A `SingleFlightResult<T>` containing the value and whether the caller led the execution.
     * @throws {CacheError} With code `'ABORTED'` if the caller's context aborts.
     */
    run<T>(key: CacheKey, task: (sharedSignal: AbortSignal) => Promise<T>, waiter: OperationContext): Promise<SingleFlightResult<T>>;
}
//# sourceMappingURL=singleFlight.d.ts.map