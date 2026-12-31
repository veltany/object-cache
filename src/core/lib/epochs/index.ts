import type { ConsistencyModel, EntryHeader, IEpochStore, OperationContext } from './../../../types';

/** Scope id for whole-namespace invalidation. */
export const nsScope = (namespace: string): string => `ns:${namespace}`;

/** Scope id for tag invalidation (tags are namespace-scoped, NOT tenant-scoped). */
export const tagScope = (namespace: string, tag: string): string => `tag:${namespace}:${tag}`;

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
export class EpochTracker {
  private readonly known = new Set<string>();

  constructor(
    private readonly store: IEpochStore,
    private readonly consistency: ConsistencyModel,
  ) {}

  /** Authoritative capture (always hits the store, so a stale local cache can't mint stale epochs). */
  public async capture(namespace: string, tags: readonly string[], ctx: OperationContext): Promise<EpochSnapshot> {
    return this.complete({ generation: 0, tagEpochs: {} }, namespace, tags, ctx);
  }

  /** Extends a previous snapshot with any scopes it does not cover yet (keeps earlier epochs). */
  public async complete(
    prior: EpochSnapshot,
    namespace: string,
    tags: readonly string[],
    ctx: OperationContext,
  ): Promise<EpochSnapshot> {
    const scopes = [nsScope(namespace), ...tags.map((t) => tagScope(namespace, t))].filter(
      (s) => !(s in prior.tagEpochs),
    );
    const values = await Promise.all(scopes.map((s) => this.read(s, ctx, true)));
    const tagEpochs: Record<string, number> = { ...prior.tagEpochs };
    scopes.forEach((s, i) => (tagEpochs[s] = values[i]!));
    return { generation: tagEpochs[nsScope(namespace)] ?? prior.generation, tagEpochs };
  }

  /** True when no recorded epoch is behind the current one. `strong` bypasses the local epoch cache. */
  public async verify(header: EntryHeader, ctx: OperationContext, strong = false): Promise<boolean> {
    const recorded = header.tagEpochs;
    if (!recorded) return true;
    const mustBeFresh = strong || this.consistency.kind === 'strong';
    for (const [scope, epoch] of Object.entries(recorded)) {
      if (epoch < (await this.read(scope, ctx, mustBeFresh))) return false;
    }
    return true;
  }

  /** Synchronous check against cached epochs only (unknown scopes are assumed current). */
  public verifySync(header: EntryHeader): boolean {
    const recorded = header.tagEpochs;
    if (!recorded) return true;
    return Object.entries(recorded).every(([scope, epoch]) => epoch >= (this.store.currentCached(scope) ?? 0));
  }

  /** Invalidates a scope; returns the new epoch. */
  public async bump(scope: string, ctx: OperationContext): Promise<number> {
    this.known.add(scope);
    return this.store.bump(scope, ctx);
  }

  /** Re-reads a scope from the store (refreshes the local cache). */
  public async refresh(scope: string, ctx: OperationContext): Promise<number> {
    this.known.add(scope);
    return this.store.current(scope, ctx);
  }

  /** Anti-entropy: refreshes every scope this node has ever seen. Returns how many were refreshed. */
  public async refreshAll(ctx: OperationContext): Promise<number> {
    const scopes = [...this.known];
    await Promise.all(scopes.map((s) => this.store.current(s, ctx)));
    return scopes.length;
  }

  private async read(scope: string, ctx: OperationContext, strong: boolean): Promise<number> {
    this.known.add(scope);
    if (!strong) {
      const cached = this.store.currentCached(scope);
      if (cached !== undefined) return cached;
    }
    return this.store.current(scope, ctx);
  }
}
