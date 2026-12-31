import {
    EpochMs,
    IDistributedLockProvider,
    IFencedLease,
    LockOptions,
    OperationContext
} from "./../../../types";
import { CacheError } from "./../error";

import { FencedLease } from "./fencedLease";

/**
 * Enterprise-grade in-memory Distributed Lock Provider (`IDistributedLockProvider`).
 *
 * Supports lease acquisition, monotonic fencing token generation, and auto-renewals.
 *
 * @public
 */
export class InMemoryDistributedLockProvider implements IDistributedLockProvider {
  private readonly locks = new Map<string, { token: bigint; expiresAt: EpochMs }>();
  private tokenCounter = 0n;

  /**
   * Acquires a distributed lock with fencing tokens and lease options.
   *
   * @param resource - The resource identifier to lock.
   * @param options - Lock configuration (`ttlMs`, `waitMs`, `autoRenew`).
   * @param ctx - The operation context.
   * @returns An `IFencedLease` or `undefined` if acquisition timed out within `waitMs`.
   */
  public async acquire(
    resource: string,
    options: LockOptions,
    ctx: OperationContext
  ): Promise<IFencedLease | undefined> {
    if (ctx.signal.aborted) {
      throw CacheError.from(ctx.signal.reason, "ABORTED");
    }

    const startTime = Date.now();
    const waitLimit = options.waitMs ?? 0;

    while (true) {
      if (ctx.signal.aborted) {
        throw CacheError.from(ctx.signal.reason, "ABORTED");
      }

      const now = Date.now();
      const existing = this.locks.get(resource);
      const isExpired = existing && now >= existing.expiresAt;

      if (!existing || isExpired) {
        // Acquire lock
        this.tokenCounter++;
        const fencingToken = this.tokenCounter;
        const expiresAt = now + options.ttlMs;

        this.locks.set(resource, { token: fencingToken, expiresAt });

        return new FencedLease(resource, fencingToken, options.ttlMs, async (newTtlMs) => {
          const current = this.locks.get(resource);
          if (!current || current.token !== fencingToken) {
            return false;
          }
          current.expiresAt = Date.now() + newTtlMs;
          return true;
        });
      }

      // If waitMs is 0 (try-lock), return undefined immediately
      if (waitLimit <= 0 || Date.now() - startTime >= waitLimit) {
        return undefined;
      }

      // Poll interval
      await new Promise(resolve => setTimeout(resolve, 50));
    }
  }
}
