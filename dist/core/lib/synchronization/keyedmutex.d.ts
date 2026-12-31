import { CacheKey, DurationMs, IKeyedMutex, IReleasable, OperationContext } from "./../../../types";
export { SingleFlight } from "./singleFlight";
/**
 * Enterprise-grade Keyed Mutex implementation providing process-local,
 * async-safe, FIFO, abortable mutual exclusion.
 *
 * @public
 */
export declare class KeyedMutex implements IKeyedMutex {
    private readonly queues;
    private readonly lockedKeys;
    /**
     * Acquires an exclusive lock for a given cache key.
     *
     * @param key - The target key to lock.
     * @param options - Optional timeout configuration for acquisition.
     * @param ctx - The operation context governing cancellation and deadlines.
     * @returns An `IReleasable` token that must be called to release the lock.
     * @throws {CacheError} With code `'LOCK_TIMEOUT'` or `'ABORTED'`.
     */
    acquire(key: CacheKey, options: {
        readonly timeoutMs?: DurationMs;
    }, ctx: OperationContext): Promise<IReleasable>;
    /**
     * Creates an `IReleasable` token that unlocks the key and dispatches the next waiter in FIFO order.
     *
     * @internal
     */
    private createReleasable;
    /**
     * Helper to trigger next queued request.
     *
     * @internal
     */
    private releaseNext;
    /**
     * Removes a pending request from the FIFO queue upon timeout or cancellation.
     *
     * @internal
     */
    private removeQueueRequest;
}
//# sourceMappingURL=keyedmutex.d.ts.map