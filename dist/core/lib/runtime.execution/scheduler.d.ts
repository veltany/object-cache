import { BackgroundTask, DurationMs, IBackgroundScheduler, OperationContext } from "../../../types";
/**
 * Enterprise-grade background task scheduler with concurrency throttling,
 * deduplication, backpressure management, and graceful draining.
 *
 * Ensures background tasks (such as SWR refreshes and write-behinds) never produce
 * unhandled rejections and respect operational lifecycles.
 *
 * @public
 */
export declare class BackgroundScheduler implements IBackgroundScheduler {
    private readonly maxConcurrency;
    private readonly maxQueueSize;
    private activeCount;
    private readonly queue;
    private readonly activeDedupeKeys;
    private readonly activePromises;
    /**
     * Creates a new instance of `BackgroundScheduler`.
     *
     * @param options - Configuration options for concurrency limits and backpressure queue capacity.
     */
    constructor(options?: {
        readonly maxConcurrency?: number;
        readonly maxQueueSize?: number;
    });
    /**
     * Gets the total count of currently queued and actively executing tasks.
     */
    get pending(): number;
    /**
     * Schedules a background task for asynchronous execution.
     *
     * - If the task provides a `dedupeKey` that is already active or pending, it is deduplicated.
     * - If the queue exceeds `maxQueueSize`, backpressure rejects the task.
     *
     * @param task - The background task to execute.
     * @param options - Optional delay before task execution.
     * @returns The scheduling outcome (`'queued'`, `'deduplicated'`, or `'rejected'`).
     */
    schedule(task: BackgroundTask, options?: {
        readonly delayMs?: DurationMs;
    }): 'queued' | 'deduplicated' | 'rejected';
    /**
     * Awaits completion of all currently queued and active background tasks,
     * respecting operation cancellation and deadlines.
     *
     * @param ctx - The operation context governing cancellation and deadlines.
     * @throws {CacheError} With code `'ABORTED'` if the context signal aborts during drainage.
     */
    drain(ctx: OperationContext): Promise<void>;
    /**
     * Pumps tasks from the queue up to the concurrency limit.
     *
     * @internal
     */
    private processQueue;
}
//# sourceMappingURL=scheduler.d.ts.map