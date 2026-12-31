import { IDistributedLockProvider, IFencedLease, LockOptions, OperationContext } from "./../../../types";
/**
 * Enterprise-grade in-memory Distributed Lock Provider (`IDistributedLockProvider`).
 *
 * Supports lease acquisition, monotonic fencing token generation, and auto-renewals.
 *
 * @public
 */
export declare class InMemoryDistributedLockProvider implements IDistributedLockProvider {
    private readonly locks;
    private tokenCounter;
    /**
     * Acquires a distributed lock with fencing tokens and lease options.
     *
     * @param resource - The resource identifier to lock.
     * @param options - Lock configuration (`ttlMs`, `waitMs`, `autoRenew`).
     * @param ctx - The operation context.
     * @returns An `IFencedLease` or `undefined` if acquisition timed out within `waitMs`.
     */
    acquire(resource: string, options: LockOptions, ctx: OperationContext): Promise<IFencedLease | undefined>;
}
//# sourceMappingURL=distributionLock.d.ts.map