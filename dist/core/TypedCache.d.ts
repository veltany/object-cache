import type { BatchFetcher, BatchReadResult, BatchWriteResult, CacheLookup, CallerContext, DurationMs, EngineInternals, ExtendedNamespaceDefinition, FetchContext, FetchOptions, FetchResult, Fetcher, ISchema, ITypedCache, LogicalKey, NamespaceDefaults, ReadOptions, Tag, Updater, WriteOptions, WriteOutcome } from './../types';
/** State a handle carries; derived handles (`forTenant`, `withDefaults`) get a fresh binding. */
export interface TypedCacheBinding {
    readonly tenantId?: string;
    readonly defaults: NamespaceDefaults;
}
/**
 * Production implementation of {@link ITypedCache}: a namespace-bound, schema-validated,
 * tenant-isolated handle over the engine's byte pipeline and resilience stack.
 *
 * ### Behavioural guarantees
 * - **Freshness model**: an entry is *fresh* until `staleAt`, *stale* until `expiresAt`, then gone.
 *   (`ttlMs` = fresh window, `staleTtlMs` = extra stale-servable window.)
 * - **Failure model**: infrastructure faults follow {@link FailureMode}; caller bugs (schema,
 *   policy, size) and caller aborts ALWAYS throw. Poison entries (corrupt/tampered/undecodable)
 *   become a miss and are quarantined, never an exception.
 * - **Invalidation is never silently dropped**: `delete`, `deleteMany`, `invalidateByTag` and
 *   `clear` propagate infrastructure errors regardless of {@link FailureMode}, because swallowing
 *   them would leave data the caller believes is gone.
 * - **Isolation**: a tenant-bound handle rejects operations naming a different tenant.
 *
 * @typeParam T Value type of the namespace.
 * @public
 */
export declare class TypedCache<T> implements ITypedCache<T> {
    private readonly def;
    private readonly eng;
    private readonly binding;
    readonly namespace: string;
    constructor(def: ExtendedNamespaceDefinition<T>, eng: EngineInternals, binding: TypedCacheBinding);
    /** @inheritdoc */
    get(key: LogicalKey, options?: ReadOptions): Promise<T | undefined>;
    /** @inheritdoc */
    lookup(key: LogicalKey, options?: ReadOptions): Promise<CacheLookup<T>>;
    /**
     * Existence check honouring expiry, epochs and negative entries. Note: this transfers the payload
     * (but does not decode it) because validity lives in the entry header; `backend.has` cannot tell
     * a live value from an expired one or a negative marker.
     */
    has(key: LogicalKey, options?: ReadOptions): Promise<boolean>;
    /** @inheritdoc */
    set(key: LogicalKey, value: T, options?: WriteOptions): Promise<WriteOutcome>;
    /** @inheritdoc */
    delete(key: LogicalKey, options?: CallerContext): Promise<boolean>;
    /**
     * Resets the entry's lifetime to `ttlMs` (preserving its stale window). Because expiry lives in the
     * sealed header, this re-seals and rewrites the entry (CAS-guarded when the backend issues tokens)
     * rather than calling `adapter.touch`, which would not extend the header's logical expiry.
     *
     * @returns `false` when the entry is absent, expired, invalidated, or lost a CAS race.
     */
    touch(key: LogicalKey, ttlMs: DurationMs, options?: CallerContext): Promise<boolean>;
    /** @inheritdoc */
    getMany(keys: readonly LogicalKey[], options?: ReadOptions): Promise<BatchReadResult<T>>;
    /**
     * Validates, encodes and writes entries in adapter-sized batches. All entries share one
     * {@link WriteOptions}; `condition.kind === 'if-cas'` is rejected (a single token cannot guard many keys).
     */
    setMany(entries: ReadonlyMap<LogicalKey, T> | Iterable<readonly [LogicalKey, T]>, options?: WriteOptions): Promise<BatchWriteResult>;
    /** Always propagates infrastructure errors (see class docs). */
    deleteMany(keys: readonly LogicalKey[], options?: CallerContext): Promise<number>;
    /** @inheritdoc */
    getOrFetch(key: LogicalKey, fetcher: Fetcher<T>, options?: FetchOptions): Promise<T | undefined>;
    /** @inheritdoc */
    getOrFetchEntry(key: LogicalKey, fetcher: Fetcher<T>, options?: FetchOptions): Promise<CacheLookup<T>>;
    /** Forces an origin call (still coalesced/protected); the current entry remains the fallback. */
    refresh(key: LogicalKey, fetcher: Fetcher<T>, options?: FetchOptions): Promise<CacheLookup<T>>;
    /**
     * Batch read-through. Only missing keys reach `fetcher`, in ONE call. Not coalesced across callers
     * (use per-key `getOrFetch` when stampede protection matters more than round-trips). Stale keys are
     * served immediately and refreshed in one background batch unless `staleWhileRevalidate === false`.
     * Keys that cannot be resolved (origin failure with no fallback) are reported in `errors`.
     */
    getOrFetchMany(keys: readonly LogicalKey[], fetcher: BatchFetcher<T>, options?: FetchOptions): Promise<BatchReadResult<T>>;
    /**
     * Atomic read-modify-write.
     * - Backend with CAS → optimistic loop (≤ {@link MAX_UPDATE_ATTEMPTS}) → `CAS_CONFLICT` when exhausted.
     * - Otherwise → process mutex, plus a fenced distributed lease when the backend is shared.
     *
     * The updated entry uses the namespace default TTL unless `options.ttlMs` is given. Returning
     * `undefined` from `updater` deletes the key (unconditionally — CAS cannot express deletion).
     */
    update(key: LogicalKey, updater: Updater<T>, options?: WriteOptions): Promise<T | undefined>;
    /** @inheritdoc */
    memoize<A extends readonly unknown[]>(fn: (...args: [...A, FetchContext<T>]) => Promise<FetchResult<T>>, keyFn: (...args: A) => LogicalKey, defaults?: FetchOptions): (...args: A) => Promise<T | undefined>;
    /**
     * Invalidates every entry carrying `tag`. Strategy: epoch bump when `distributed.tagStrategy === 'epoch'`
     * (O(1), lazy), else the adapter's native tag index, else a bounded scan. Tags are namespace-scoped,
     * not tenant-scoped under the epoch strategy — embed the tenant id in the tag for tenant-level control.
     *
     * @throws CacheError `UNSUPPORTED_CAPABILITY` when no strategy is available.
     */
    invalidateByTag(tag: Tag, options?: CallerContext): Promise<void>;
    /**
     * Clears the namespace: O(1) epoch bump (all tenants) when available and the handle is unbound;
     * otherwise a prefix delete (tenant-scoped for tenant-bound handles). Epoch clears are logical —
     * storage is reclaimed by TTL/eviction.
     */
    clear(options?: CallerContext): Promise<void>;
    /** Derives a tenant-bound handle. Re-binding a bound handle to a different tenant is forbidden. */
    forTenant(tenantId: string): ITypedCache<T>;
    /**
     * Derives a handle with a new or refined schema and type parameter `NewT`.
     * Preserves current tenant bindings and default configuration options.
     */
    withSchema<NewT>(schema?: ISchema<NewT>): ITypedCache<NewT>;
    /** Derives a handle with overridden defaults (merged over the current ones; `undefined` is ignored). */
    withDefaults(defaults: Partial<NamespaceDefaults>): ITypedCache<T>;
    private get d();
    private now;
    /** Admission → context → span → timing → error bookkeeping, shared by every public operation. */
    private run;
    private resolveTenant;
    private pk;
    private policy;
    /** Normalizes anything thrown into a CacheError, classifying aborts/deadlines correctly. */
    private norm;
    /** fail-open swallows INFRA faults only; aborts, caller bugs and policy errors always propagate. */
    private degrade;
    /** Executes an adapter call under the engine's adapter-level resilience profile. */
    private io;
    private lookupOp;
    /** Reads and interprets one key. Throws infra errors (callers decide how to degrade). */
    private readOne;
    private rawGet;
    private rawGetMany;
    private readBatch;
    /** Header-only validity check: hard expiry → epochs → negative/stale/fresh. Never decodes the payload. */
    private inspect;
    private interpret;
    /**
     * Decodes + validates. Poison (corrupt, tampered, unmigratable, undecodable) → quarantine + miss.
     * Transient faults (retryable hook errors such as a KMS outage) propagate so valid data is NOT deleted.
     */
    private decode;
    /** Validates (or migrates) decoded data; error messages never include cached values. */
    private fromSchema;
    private metaOf;
    private validateForWrite;
    /** Origin output is untrusted: it must satisfy the schema before it is cached or returned. */
    private validateFetched;
    private assertTag;
    /** Resolves TTLs/jitter/tags once; `override` carries per-fetch-result values (tags are unioned). */
    private plan;
    private metaOfPlan;
    private hitLookup;
    private snapshot;
    private encodeValue;
    private encodeEntry;
    /** Writes one entry (honouring `WriteOptions.tiers`) and announces it to peers when stored. */
    private persist;
    private persistToTiers;
    /** Encodes and writes many entries with one adapter call per chunk; partial failure is reported per key. */
    private persistBatch;
    private afterStore;
    private fetchEntry;
    private originFetch;
    /**
     * The single origin call (runs once per coalesced group). Order of operations is deliberate:
     * lock → (cluster) re-check cache → capture epochs → origin → validate → serialize → store.
     */
    private produce;
    /** Runs the fetcher under the origin's breaker/retry/timeout; errors are normalized for breaker accounting. */
    private callOrigin;
    /**
     * Cache-write after a successful origin call. The fetched value is already in hand, so ANY store
     * failure is reported (event) but never fails the read-through — except infra faults under fail-closed.
     */
    private storeQuietly;
    /** Evaluates the fallback chain in order; returns `undefined` when nothing applies. */
    private runFallbacks;
    private zeroPlan;
    private chainOf;
    private coalesceScope;
    private originProfile;
    /** Gives raw fetcher faults breaker-friendly semantics (`FETCH_FAILED` counts; aborts never do). */
    private wrapFetchError;
    private abortReason;
    /** XFetch: refresh early with probability rising as expiry nears, scaled by measured origin cost. */
    private shouldRefreshEarly;
    /** Deduplicated background refresh; never reuses the (finished) caller's signal. */
    private scheduleRefresh;
    private scheduleBatchRefresh;
    private readForUpdate;
    private removeAfterUpdate;
    private updateLocked;
    private backoff;
    private scanDeleteByTag;
}
//# sourceMappingURL=TypedCache.d.ts.map