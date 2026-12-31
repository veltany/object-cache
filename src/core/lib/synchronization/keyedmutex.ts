import {
    CacheKey,
    DurationMs,
    IKeyedMutex,
    IReleasable,
    OperationContext
} from "./../../../types";
import { CacheError } from "./../error";
export { SingleFlight } from "./singleFlight";

/**
 * Enterprise-grade Keyed Mutex implementation providing process-local,
 * async-safe, FIFO, abortable mutual exclusion.
 *
 * @public
 */
export class KeyedMutex implements IKeyedMutex {
  private readonly queues = new Map<CacheKey, Array<{
    resolve: (releasable: IReleasable) => void;
    reject: (err: CacheError) => void;
    ctx: OperationContext;
  }>>();
  private readonly lockedKeys = new Set<CacheKey>();

  /**
   * Acquires an exclusive lock for a given cache key.
   *
   * @param key - The target key to lock.
   * @param options - Optional timeout configuration for acquisition.
   * @param ctx - The operation context governing cancellation and deadlines.
   * @returns An `IReleasable` token that must be called to release the lock.
   * @throws {CacheError} With code `'LOCK_TIMEOUT'` or `'ABORTED'`.
   */
  public async acquire(
    key: CacheKey,
    options: { readonly timeoutMs?: DurationMs },
    ctx: OperationContext
  ): Promise<IReleasable> {
    if (ctx.signal.aborted) {
      throw CacheError.from(ctx.signal.reason, "ABORTED", { redactedKey: key });
    }

    // Fast path: if not locked, acquire immediately
    if (!this.lockedKeys.has(key)) {
      this.lockedKeys.add(key);
      return this.createReleasable(key);
    }

    // Slow path: enqueue request in strict FIFO order
    return new Promise<IReleasable>((resolve, reject) => {
      let queue = this.queues.get(key);
      if (!queue) {
        queue = [];
        this.queues.set(key, queue);
      }

      let timeoutTimer: NodeJS.Timeout | undefined = undefined;

      const request = {
        resolve: (rel: IReleasable) => {
          if (timeoutTimer) clearTimeout(timeoutTimer);
          resolve(rel);
        },
        reject: (err: CacheError) => {
          if (timeoutTimer) clearTimeout(timeoutTimer);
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

        if (typeof (timeoutTimer as any).unref === 'function') {
          (timeoutTimer as any).unref();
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
  private createReleasable(key: CacheKey): IReleasable {
    let released = false;
    return {
      release: () => {
        if (released) return;
        released = true;

        const queue = this.queues.get(key);
        if (queue && queue.length > 0) {
          const nextRequest = queue.shift()!;
          if (queue.length === 0) {
            this.queues.delete(key);
          }
          if (!nextRequest.ctx.signal.aborted) {
            nextRequest.resolve(this.createReleasable(key));
            return;
          } else {
            // If the next waiter aborted, skip and try the subsequent one
            nextRequest.reject(CacheError.from(nextRequest.ctx.signal.reason, "ABORTED", { redactedKey: key }));
            this.releaseNext(key);
          }
        } else {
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
  private releaseNext(key: CacheKey): void {
    const queue = this.queues.get(key);
    if (queue && queue.length > 0) {
      const nextRequest = queue.shift()!;
      if (queue.length === 0) {
        this.queues.delete(key);
      }
      if (!nextRequest.ctx.signal.aborted) {
        nextRequest.resolve(this.createReleasable(key));
      } else {
        nextRequest.reject(CacheError.from(nextRequest.ctx.signal.reason, "ABORTED", { redactedKey: key }));
        this.releaseNext(key);
      }
    } else {
      this.lockedKeys.delete(key);
    }
  }

  /**
   * Removes a pending request from the FIFO queue upon timeout or cancellation.
   *
   * @internal
   */
  private removeQueueRequest(key: CacheKey, request: any): void {
    const queue = this.queues.get(key);
    if (!queue) return;
    const index = queue.indexOf(request);
    if (index !== -1) {
      queue.splice(index, 1);
    }
    if (queue.length === 0) {
      this.queues.delete(key);
    }
  }
}
