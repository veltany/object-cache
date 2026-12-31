import { CacheError } from "./../error";
export { SingleFlight } from "./singleFlight";
/**
 * Enterprise-grade Keyed Mutex implementation providing process-local,
 * async-safe, FIFO, abortable mutual exclusion.
 *
 * @public
 */
export class KeyedMutex {
    queues = new Map();
    lockedKeys = new Set();
    /**
     * Acquires an exclusive lock for a given cache key.
     *
     * @param key - The target key to lock.
     * @param options - Optional timeout configuration for acquisition.
     * @param ctx - The operation context governing cancellation and deadlines.
     * @returns An `IReleasable` token that must be called to release the lock.
     * @throws {CacheError} With code `'LOCK_TIMEOUT'` or `'ABORTED'`.
     */
    async acquire(key, options, ctx) {
        if (ctx.signal.aborted) {
            throw CacheError.from(ctx.signal.reason, "ABORTED", { redactedKey: key });
        }
        // Fast path: if not locked, acquire immediately
        if (!this.lockedKeys.has(key)) {
            this.lockedKeys.add(key);
            return this.createReleasable(key);
        }
        // Slow path: enqueue request in strict FIFO order
        return new Promise((resolve, reject) => {
            let queue = this.queues.get(key);
            if (!queue) {
                queue = [];
                this.queues.set(key, queue);
            }
            let timeoutTimer = undefined;
            const request = {
                resolve: (rel) => {
                    if (timeoutTimer)
                        clearTimeout(timeoutTimer);
                    resolve(rel);
                },
                reject: (err) => {
                    if (timeoutTimer)
                        clearTimeout(timeoutTimer);
                    reject(err);
                },
                ctx
            };
            if (options.timeoutMs !== undefined && options.timeoutMs > 0) {
                timeoutTimer = setTimeout(() => {
                    this.removeQueueRequest(key, request);
                    reject(new CacheError(`Lock acquisition timed out after ${options.timeoutMs}ms`, "LOCK_TIMEOUT", {
                        redactedKey: key,
                        retryable: true
                    }));
                }, options.timeoutMs);
                if (typeof timeoutTimer.unref === 'function') {
                    timeoutTimer.unref();
                }
            }
            ctx.signal.addEventListener('abort', () => {
                this.removeQueueRequest(key, request);
                reject(CacheError.from(ctx.signal.reason, "ABORTED", { redactedKey: key }));
            }, { once: true });
            queue.push(request);
        });
    }
    /**
     * Creates an `IReleasable` token that unlocks the key and dispatches the next waiter in FIFO order.
     *
     * @internal
     */
    createReleasable(key) {
        let released = false;
        return {
            release: () => {
                if (released)
                    return;
                released = true;
                const queue = this.queues.get(key);
                if (queue && queue.length > 0) {
                    const nextRequest = queue.shift();
                    if (queue.length === 0) {
                        this.queues.delete(key);
                    }
                    if (!nextRequest.ctx.signal.aborted) {
                        nextRequest.resolve(this.createReleasable(key));
                        return;
                    }
                    else {
                        // If the next waiter aborted, skip and try the subsequent one
                        nextRequest.reject(CacheError.from(nextRequest.ctx.signal.reason, "ABORTED", { redactedKey: key }));
                        this.releaseNext(key);
                    }
                }
                else {
                    this.lockedKeys.delete(key);
                }
            }
        };
    }
    /**
     * Helper to trigger next queued request.
     *
     * @internal
     */
    releaseNext(key) {
        const queue = this.queues.get(key);
        if (queue && queue.length > 0) {
            const nextRequest = queue.shift();
            if (queue.length === 0) {
                this.queues.delete(key);
            }
            if (!nextRequest.ctx.signal.aborted) {
                nextRequest.resolve(this.createReleasable(key));
            }
            else {
                nextRequest.reject(CacheError.from(nextRequest.ctx.signal.reason, "ABORTED", { redactedKey: key }));
                this.releaseNext(key);
            }
        }
        else {
            this.lockedKeys.delete(key);
        }
    }
    /**
     * Removes a pending request from the FIFO queue upon timeout or cancellation.
     *
     * @internal
     */
    removeQueueRequest(key, request) {
        const queue = this.queues.get(key);
        if (!queue)
            return;
        const index = queue.indexOf(request);
        if (index !== -1) {
            queue.splice(index, 1);
        }
        if (queue.length === 0) {
            this.queues.delete(key);
        }
    }
}
