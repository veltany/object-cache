import {
    BackgroundTask,
    DurationMs,
    IBackgroundScheduler,
    OperationContext
} from "../../../types";
import { CacheError } from "./../error";



/**
 * Enterprise-grade background task scheduler with concurrency throttling,
 * deduplication, backpressure management, and graceful draining.
 *
 * Ensures background tasks (such as SWR refreshes and write-behinds) never produce
 * unhandled rejections and respect operational lifecycles.
 *
 * @public
 */
export class BackgroundScheduler implements IBackgroundScheduler {
  private readonly maxConcurrency: number;
  private readonly maxQueueSize: number;
  private activeCount = 0;
  private readonly queue: Array<{ readonly task: BackgroundTask; readonly delayMs?: DurationMs }> = [];
  private readonly activeDedupeKeys = new Set<string>();
  private readonly activePromises = new Set<Promise<void>>();

  /**
   * Creates a new instance of `BackgroundScheduler`.
   *
   * @param options - Configuration options for concurrency limits and backpressure queue capacity.
   */
  constructor(options: {
    readonly maxConcurrency?: number;
    readonly maxQueueSize?: number;
  } = {}) {
    this.maxConcurrency = options.maxConcurrency ?? 16;
    this.maxQueueSize = options.maxQueueSize ?? 1024;
  }

  /**
   * Gets the total count of currently queued and actively executing tasks.
   */
  public get pending(): number {
    return this.queue.length + this.activeCount;
  }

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
  public schedule(
    task: BackgroundTask,
    options?: { readonly delayMs?: DurationMs }
  ): 'queued' | 'deduplicated' | 'rejected' {
    if (task.dedupeKey && this.activeDedupeKeys.has(task.dedupeKey)) {
      return 'deduplicated';
    }

    if (this.queue.length >= this.maxQueueSize) {
      return 'rejected';
    }

    if (task.dedupeKey) {
      this.activeDedupeKeys.add(task.dedupeKey);
    }

    this.queue.push({ task, delayMs: options?.delayMs });
    this.processQueue();

    return 'queued';
  }

  /**
   * Awaits completion of all currently queued and active background tasks,
   * respecting operation cancellation and deadlines.
   *
   * @param ctx - The operation context governing cancellation and deadlines.
   * @throws {CacheError} With code `'ABORTED'` if the context signal aborts during drainage.
   */
  public async drain(ctx: OperationContext): Promise<void> {
    while (this.queue.length > 0 || this.activeCount > 0) {
      if (ctx.signal.aborted) {
        throw CacheError.from(ctx.signal.reason, "ABORTED", {
          redactedKey: undefined
        });
      }

      await Promise.race([
        Promise.all(Array.from(this.activePromises)),
        new Promise(resolve => setTimeout(resolve, 25))
      ]);
    }
  }

  /**
   * Pumps tasks from the queue up to the concurrency limit.
   *
   * @internal
   */
  private processQueue(): void {
    while (this.activeCount < this.maxConcurrency && this.queue.length > 0) {
      const item = this.queue.shift();
      if (!item) break;

      this.activeCount++;

      const execute = async () => {
        try {
          if (item.delayMs !== undefined && item.delayMs > 0) {
            await new Promise(resolve => setTimeout(resolve, item.delayMs));
          }

          const controller = new AbortController();
          const taskPromise = item.task.run(controller.signal);
          this.activePromises.add(taskPromise);

          await taskPromise;
        } catch (err) {
          // Route errors to telemetry/logging rather than unhandled rejections
        } finally {
          if (item.task.dedupeKey) {
            this.activeDedupeKeys.delete(item.task.dedupeKey);
          }
          this.activePromises.delete(item.task as any);
          this.activeCount--;
          this.processQueue();
        }
      };

      execute().catch(() => {});
    }
  }
}
