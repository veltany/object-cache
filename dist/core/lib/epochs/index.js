/** Scope id for whole-namespace invalidation. */
export const nsScope = (namespace) => `ns:${namespace}`;
/** Scope id for tag invalidation (tags are namespace-scoped, NOT tenant-scoped). */
export const tagScope = (namespace, tag) => `tag:${namespace}:${tag}`;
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
    store;
    consistency;
    known = new Set();
    constructor(store, consistency) {
        this.store = store;
        this.consistency = consistency;
    }
    /** Authoritative capture (always hits the store, so a stale local cache can't mint stale epochs). */
    async capture(namespace, tags, ctx) {
        return this.complete({ generation: 0, tagEpochs: {} }, namespace, tags, ctx);
    }
    /** Extends a previous snapshot with any scopes it does not cover yet (keeps earlier epochs). */
    async complete(prior, namespace, tags, ctx) {
        const scopes = [nsScope(namespace), ...tags.map((t) => tagScope(namespace, t))].filter((s) => !(s in prior.tagEpochs));
        const values = await Promise.all(scopes.map((s) => this.read(s, ctx, true)));
        const tagEpochs = { ...prior.tagEpochs };
        scopes.forEach((s, i) => (tagEpochs[s] = values[i]));
        return { generation: tagEpochs[nsScope(namespace)] ?? prior.generation, tagEpochs };
    }
    /** True when no recorded epoch is behind the current one. `strong` bypasses the local epoch cache. */
    async verify(header, ctx, strong = false) {
        const recorded = header.tagEpochs;
        if (!recorded)
            return true;
        const mustBeFresh = strong || this.consistency.kind === 'strong';
        for (const [scope, epoch] of Object.entries(recorded)) {
            if (epoch < (await this.read(scope, ctx, mustBeFresh)))
                return false;
        }
        return true;
    }
    /** Synchronous check against cached epochs only (unknown scopes are assumed current). */
    verifySync(header) {
        const recorded = header.tagEpochs;
        if (!recorded)
            return true;
        return Object.entries(recorded).every(([scope, epoch]) => epoch >= (this.store.currentCached(scope) ?? 0));
    }
    /** Invalidates a scope; returns the new epoch. */
    async bump(scope, ctx) {
        this.known.add(scope);
        return this.store.bump(scope, ctx);
    }
    /** Re-reads a scope from the store (refreshes the local cache). */
    async refresh(scope, ctx) {
        this.known.add(scope);
        return this.store.current(scope, ctx);
    }
    /** Anti-entropy: refreshes every scope this node has ever seen. Returns how many were refreshed. */
    async refreshAll(ctx) {
        const scopes = [...this.known];
        await Promise.all(scopes.map((s) => this.store.current(s, ctx)));
        return scopes.length;
    }
    async read(scope, ctx, strong) {
        this.known.add(scope);
        if (!strong) {
            const cached = this.store.currentCached(scope);
            if (cached !== undefined)
                return cached;
        }
        return this.store.current(scope, ctx);
    }
}
