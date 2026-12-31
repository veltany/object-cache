import { CacheError } from "./../error";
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
export class SingleFlight {
    flights = new Map();
    /**
     * Gets the total number of keys currently in flight (telemetry gauge).
     */
    get inFlight() {
        return this.flights.size;
    }
    /**
     * Executes a task for a given key or coalesces into an ongoing execution.
     *
     * @param key - The physical cache key being fetched.
     * @param task - The asynchronous task factory (origin fetcher).
     * @param waiter - The operation context of the current caller.
     * @returns A `SingleFlightResult<T>` containing the value and whether the caller led the execution.
     * @throws {CacheError} With code `'ABORTED'` if the caller's context aborts.
     */
    async run(key, task, waiter) {
        if (waiter.signal.aborted) {
            throw CacheError.from(waiter.signal.reason, "ABORTED", { redactedKey: key });
        }
        let flight = this.flights.get(key);
        let isLeader = false;
        if (!flight) {
            isLeader = true;
            const controller = new AbortController();
            const cleanupListeners = new Map();
            const promise = (async () => {
                try {
                    return await task(controller.signal);
                }
                finally {
                    this.flights.delete(key);
                }
            })();
            flight = {
                promise,
                controller,
                waiterCount: 0,
                cleanupListeners
            };
            this.flights.set(key, flight);
        }
        flight.waiterCount++;
        // Register abort listener for this specific waiter
        const abortListener = () => {
            if (!flight)
                return;
            flight.waiterCount--;
            // If all waiters have aborted, abort the shared task execution
            if (flight.waiterCount <= 0 && !flight.controller.signal.aborted) {
                flight.controller.abort(new CacheError('All waiters aborted single-flight execution', "ABORTED"));
            }
        };
        waiter.signal.addEventListener('abort', abortListener, { once: true });
        flight.cleanupListeners.set(waiter, abortListener);
        try {
            // Race between waiter signal and the shared flight promise
            const result = await Promise.race([
                flight.promise,
                new Promise((_, reject) => {
                    if (waiter.signal.aborted) {
                        reject(CacheError.from(waiter.signal.reason, "ABORTED", { redactedKey: key }));
                    }
                    waiter.signal.addEventListener('abort', () => {
                        reject(CacheError.from(waiter.signal.reason, "ABORTED", { redactedKey: key }));
                    }, { once: true });
                })
            ]);
            return { value: result, leader: isLeader };
        }
        finally {
            // Clean up waiter listener
            const listener = flight.cleanupListeners.get(waiter);
            if (listener) {
                waiter.signal.removeEventListener('abort', listener);
                flight.cleanupListeners.delete(waiter);
            }
        }
    }
}
