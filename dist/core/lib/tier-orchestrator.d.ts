import type { AdapterCapabilities, AdapterHealth, AdapterWriteOptions, BatchWriteOutcome, CacheEvent, CacheKey, EncodedEntry, IBreakerRegistry, IClock, IOperationContextFactory, IResilienceExecutor, ITierOrchestrator, OperationContext, ResilienceProfile, Tag, TieredReadResult, TieringPolicy, TierSpec, TierStatus, WriteOutcome } from './../../types';
export interface TierOrchestratorOptions {
    /** Adapter id (metrics label / breaker name). Default `'tiered'`. */
    readonly id?: string;
    /** Ordered FASTEST → SLOWEST. The last writable tier is the source of truth ("authoritative"). */
    readonly tiers: readonly TierSpec[];
    readonly policy?: Partial<TieringPolicy>;
    /** Per-tier protection when a tier has no `resilience` of its own. Default: 1.5 s timeout. */
    readonly defaultTierProfile?: ResilienceProfile;
    readonly resilience?: IResilienceExecutor;
    readonly breakers?: IBreakerRegistry;
    readonly clock?: IClock;
    readonly contexts?: IOperationContextFactory;
}
/**
 * Multi-tier (hybrid) cache: an {@link ICacheAdapter} that composes other adapters (Composite pattern).
 * The engine treats `L1 ▸ L2 ▸ L3` exactly like a single backend.
 *
 * ### Behaviour
 * - **Reads** probe tiers fastest → slowest (`sequential`) or all at once (`race`). A hit is *promoted*
 *   into faster tiers in the background according to {@link TieringPolicy.promotion}.
 * - **Writes** follow `write-through` (all tiers), `write-behind` (fastest now, rest via a bounded queue)
 *   or `write-around` (authoritative tier only; faster copies are dropped). `inclusion: 'exclusive'`
 *   stores each entry in exactly one tier (the fastest that accepts it).
 * - **Fault isolation**: every tier call runs under its own breaker/timeout (`tier:<name>`). A failing
 *   tier is skipped (reported in {@link TierProvenance.skipped}) unless it is `required`.
 * - **Invalidation is never silently partial**: deletes/tag/prefix invalidations hit EVERY tier and throw
 *   if any tier fails, because a tier that missed a delete would resurrect stale data later.
 * - Pending write-behind items for a deleted key are discarded so they cannot resurrect it.
 *
 * ### Limitations (by design)
 * - `demoteOnEvict` is not supported (adapters expose no eviction callback); it is ignored.
 * - `exclusive` inclusion only makes sense when all tiers share the same scope (e.g. both `cluster`).
 * - `race` reads do not cancel the losing tiers' in-flight requests.
 * - Capabilities: `tags`/`scan` are advertised only when EVERY tier supports them; `atomic`/`locks` never.
 */
export declare class TierOrchestrator implements ITierOrchestrator {
    readonly id: string;
    readonly kind = "tiered";
    readonly capabilities: AdapterCapabilities;
    readonly policy: TieringPolicy;
    private readonly specs;
    private readonly toggles;
    private readonly resilience;
    private readonly breakers;
    private readonly profile;
    private readonly clock;
    private readonly contexts;
    private readonly redactor;
    private sink;
    private readonly lastDegraded;
    private readonly tombstones;
    private readonly hitCounters;
    private readonly queue;
    private worker?;
    private spaceWaiters;
    constructor(options: TierOrchestratorOptions);
    /** Tiers with their CURRENT runtime enable flags. */
    get tiers(): readonly TierSpec[];
    /** Receives `tier-promoted` / `tier-degraded` events (the engine wires this to its telemetry). */
    setEventSink(sink: (event: CacheEvent) => void): void;
    setTierEnabled(tier: string, enabled: {
        readonly read?: boolean;
        readonly write?: boolean;
    }): void;
    getWithProvenance(key: CacheKey, ctx: OperationContext): Promise<TieredReadResult | undefined>;
    start(ctx: OperationContext): Promise<void>;
    stop(ctx: OperationContext): Promise<void>;
    health(ctx: OperationContext): Promise<AdapterHealth>;
    status(ctx: OperationContext): Promise<readonly TierStatus[]>;
    get(key: CacheKey, ctx: OperationContext): Promise<EncodedEntry | undefined>;
    getMany(keys: readonly CacheKey[], ctx: OperationContext): Promise<ReadonlyMap<CacheKey, EncodedEntry>>;
    set(key: CacheKey, entry: EncodedEntry, options: AdapterWriteOptions, ctx: OperationContext): Promise<WriteOutcome>;
    setMany(entries: ReadonlyMap<CacheKey, EncodedEntry>, options: AdapterWriteOptions, ctx: OperationContext): Promise<BatchWriteOutcome>;
    delete(key: CacheKey, ctx: OperationContext): Promise<boolean>;
    deleteMany(keys: readonly CacheKey[], ctx: OperationContext): Promise<number>;
    has(key: CacheKey, ctx: OperationContext): Promise<boolean>;
    touch(key: CacheKey, ttlMs: number, ctx: OperationContext): Promise<boolean>;
    /** Requires every tier to be taggable (see `capabilities.tags`). */
    deleteByTag(tag: Tag, namespacePrefix: string, ctx: OperationContext): Promise<number>;
    /** Requires every tier to be scannable (see `capabilities.scan`). */
    deleteByPrefix(prefix: string, ctx: OperationContext): Promise<number>;
    /** Iterates the authoritative (slowest scannable) tier. */
    scan(prefix: string, options: {
        readonly batchSize?: number;
    }, ctx: OperationContext): AsyncIterable<CacheKey>;
    /** Waits until write-behind queues are empty (graceful shutdown, tests). */
    flushPending(ctx: OperationContext): Promise<void>;
    private readTier;
    private result;
    /** Schedules background copies of `hits` into faster tiers; returns the target tier names. */
    private promote;
    private runPromotion;
    private reachedThreshold;
    private writeTiers;
    /** Exclusive inclusion: each entry lives in the fastest tier that accepts it; other copies are dropped. */
    private writeExclusive;
    /** Writes to one tier, honouring `maxEntryBytes` and the tier's TTL policy. Throws on tier failure. */
    private writeTier;
    private merge;
    private storedKeys;
    /** Best-effort removal of now-stale faster copies (write-around / exclusive). */
    private dropFromTiers;
    private enqueue;
    private kick;
    private drainQueue;
    private purgeQueue;
    private releaseWaiters;
    /** Runs `fn` on EVERY tier; attempts all, then throws the first failure (invalidation must not be partial). */
    private fanOut;
    /** One tier call under that tier's own breaker/timeout/retry. Errors carry `tier` and `adapterId`. */
    private exec;
    private probe;
    private canRead;
    private canWrite;
    private fits;
    private expired;
    /** Tier TTL = min(ttl × factor, maxTtlMs): usually L1 ≪ L2, bounding L1 staleness. */
    private tierTtl;
    private forget;
    private bounded;
    private reasonOf;
    /** Rate-limited `tier-degraded` event (one per tier+reason per interval). */
    private degraded;
    private config;
    private unsupported;
}
//# sourceMappingURL=tier-orchestrator.d.ts.map