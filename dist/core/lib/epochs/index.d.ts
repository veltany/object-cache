import type { ConsistencyModel, EntryHeader, IEpochStore, OperationContext } from './../../../types';
/** Scope id for whole-namespace invalidation. */
export declare const nsScope: (namespace: string) => string;
/** Scope id for tag invalidation (tags are namespace-scoped, NOT tenant-scoped). */
export declare const tagScope: (namespace: string, tag: string) => string;
/** Epochs captured when an entry is written. */
export interface EpochSnapshot {
    /** Namespace epoch at capture time (stored in `EntryHeader.generation`). */
    readonly generation: number;
    /**
     * Convention: keys are fully-qualified scope ids (`ns:<ns>` and `tag:<ns>:<tag>`), so an entry is
     * self-describing and can be validated from its header alone.
     */
    readonly tagEpochs: Readonly<Record<string, number>>;
}
/**
 * Lazy, scan-free invalidation on top of an {@link IEpochStore}.
 *
 * - **Write**: capture current epochs → persisted in the header.
 * - **Read**: an entry is valid iff every recorded epoch ≥ the scope's current epoch.
 * - **Invalidate**: bump the scope's epoch; every older entry becomes invisible instantly, cluster-wide.
 *
 * Race note: callers that fetch from an origin MUST capture BEFORE calling the origin, so data read
 * before an invalidation can never be stored as if it were newer than that invalidation.
 */
export declare class EpochTracker {
    private readonly store;
    private readonly consistency;
    private readonly known;
    constructor(store: IEpochStore, consistency: ConsistencyModel);
    /** Authoritative capture (always hits the store, so a stale local cache can't mint stale epochs). */
    capture(namespace: string, tags: readonly string[], ctx: OperationContext): Promise<EpochSnapshot>;
    /** Extends a previous snapshot with any scopes it does not cover yet (keeps earlier epochs). */
    complete(prior: EpochSnapshot, namespace: string, tags: readonly string[], ctx: OperationContext): Promise<EpochSnapshot>;
    /** True when no recorded epoch is behind the current one. `strong` bypasses the local epoch cache. */
    verify(header: EntryHeader, ctx: OperationContext, strong?: boolean): Promise<boolean>;
    /** Synchronous check against cached epochs only (unknown scopes are assumed current). */
    verifySync(header: EntryHeader): boolean;
    /** Invalidates a scope; returns the new epoch. */
    bump(scope: string, ctx: OperationContext): Promise<number>;
    /** Re-reads a scope from the store (refreshes the local cache). */
    refresh(scope: string, ctx: OperationContext): Promise<number>;
    /** Anti-entropy: refreshes every scope this node has ever seen. Returns how many were refreshed. */
    refreshAll(ctx: OperationContext): Promise<number>;
    private read;
}
//# sourceMappingURL=index.d.ts.map