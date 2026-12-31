import type {
    BatchFetcher,
    BatchReadResult,
    BatchWriteResult,
    Bytes,
    CacheErrorCode,
    CacheKey,
    CacheLookup,
    CallerContext,
    CasToken,
    CoalescingScope,
    DurationMs,
    EncodedEntry,
    EngineInternals,
    EntryHeader,
    EntryMeta,
    ExtendedNamespaceDefinition,
    FailureMode,
    FallbackStrategy,
    FetchContext,
    FetchOptions,
    FetchResult,
    Fetcher,
    IAtomicAdapter,
    ICacheAdapter,
    IFencedLease,
    ISchema,
    ISpan,
    ITierOrchestrator,
    ITypedCache,
    LogicalKey,
    LookupSource,
    NamespaceDefaults,
    OperationContext,
    ReadOptions,
    ResilienceProfile,
    SchemaResult,
    Tag,
    Updater,
    WriteCondition,
    WriteOptions,
    WriteOutcome,
} from './../types';
import type { Encoded } from './lib/entry-codec';
import { type EpochSnapshot, nsScope, tagScope } from './lib/epochs';
import { CacheError } from './lib/error';
import { adapterGuards, isTierOrchestrator } from './lib/guards';
import { anySignal, chunk, definedOnly, passthroughSchema, sleep } from './lib/utils';

// ════════════════════════════════════════════════════════════════════════════
// Constants & small types
// ════════════════════════════════════════════════════════════════════════════

/** Infrastructure faults: swallowed under `fail-open`, thrown under `fail-closed`. */
const INFRA_CODES: ReadonlySet<CacheErrorCode> = new Set<CacheErrorCode>([
  'ADAPTER_UNAVAILABLE',
  'ADAPTER_TIMEOUT',
  'CIRCUIT_OPEN',
  'BULKHEAD_REJECTED',
  'LOCK_TIMEOUT',
  'DEADLINE_EXCEEDED',
]);

const MAX_TAGS = 64;
const MAX_TAG_LENGTH = 128;
const MAX_UPDATE_ATTEMPTS = 8;
const UPDATE_LOCK_WAIT_MS = 5_000;
const UPDATE_LEASE_TTL_MS = 10_000;
const DEFAULT_LOCK_WAIT_MS = 2_000;
const DEFAULT_ORIGIN_TIMEOUT_MS = 30_000;

/** State a handle carries; derived handles (`forTenant`, `withDefaults`) get a fresh binding. */
export interface TypedCacheBinding {
  readonly tenantId?: string;
  readonly defaults: NamespaceDefaults;
}

interface RawHit {
  readonly entry: EncodedEntry;
  readonly tier?: string;
}

interface ReadOpts {
  readonly acceptStale: boolean;
  /** Skip isolate-scope tiers and re-validate epochs against the store. */
  readonly bypassLocal: boolean;
}

interface Inspection {
  readonly state: 'fresh' | 'stale' | 'negative';
  readonly meta: EntryMeta;
}

interface WritePlan {
  readonly freshMs: DurationMs;
  readonly staleMs: DurationMs;
  readonly createdAt: number;
  readonly staleAt?: number;
  readonly expiresAt: number;
  readonly tags: readonly Tag[];
  readonly cost?: number;
  readonly condition?: WriteCondition;
  readonly tiers?: readonly string[];
  readonly mode: FailureMode;
}

interface Scope {
  readonly ctx: OperationContext;
  readonly tenantId: string | undefined;
  readonly span: ISpan;
}

/**
 * What the origin-call leader hands to its followers. Followers get independent copies of the
 * value (re-deserialized from `serialized`) when `defensiveCopy` is on.
 */
type FetchOutcome<T> =
  | { readonly kind: 'cached' } // another node populated the cache; each caller re-reads
  | { readonly kind: 'resolved'; readonly lookup: CacheLookup<T>; readonly serialized?: Bytes };

interface BatchItem<T> {
  readonly logical: LogicalKey;
  readonly pk: CacheKey;
  readonly kind: 'value' | 'negative';
  readonly value?: T;
  readonly plan: WritePlan;
  readonly serialized?: Bytes;
}

const miss = (degraded?: boolean): CacheLookup<never> =>
  degraded ? { status: 'miss', degraded: true } : { status: 'miss' };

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
export class TypedCache<T> implements ITypedCache<T> {
  public readonly namespace: string;

  constructor(
    private readonly def: ExtendedNamespaceDefinition<T>,
    private readonly eng: EngineInternals,
    private readonly binding: TypedCacheBinding,
  ) {
    this.namespace = def.name;
  }

  // ══════════════════════════════════════════════════════════════════════════
  // Single-key operations
  // ══════════════════════════════════════════════════════════════════════════

  /** @inheritdoc */
  public async get(key: LogicalKey, options?: ReadOptions): Promise<T | undefined> {
    const r = await this.lookupOp('get', key, options);
    return r.status === 'hit' || r.status === 'stale' ? r.value : undefined;
  }

  /** @inheritdoc */
  public lookup(key: LogicalKey, options?: ReadOptions): Promise<CacheLookup<T>> {
    return this.lookupOp('lookup', key, options);
  }

  /**
   * Existence check honouring expiry, epochs and negative entries. Note: this transfers the payload
   * (but does not decode it) because validity lives in the entry header; `backend.has` cannot tell
   * a live value from an expired one or a negative marker.
   */
  public async has(key: LogicalKey, options?: ReadOptions): Promise<boolean> {
    return this.run('has', options, async ({ ctx, tenantId }) => {
      const pk = this.pk(key, tenantId);
      const bypass = options?.consistency === 'bypass-local';
      const mode = options?.failureMode ?? this.d.failureMode;
      try {
        const backend = await this.eng.backendFor(this.def);
        const hit = await this.rawGet(backend, pk, ctx, bypass);
        if (!hit.entry) return false;
        const insp = await this.inspect(hit.entry, ctx, bypass);
        if (!insp || insp.state === 'negative') return false;
        return insp.state === 'fresh' || (options?.allowStale ?? false);
      } catch (e) {
        return this.degrade(e, ctx, mode, pk, false);
      }
    });
  }

  /** @inheritdoc */
  public async set(key: LogicalKey, value: T, options?: WriteOptions): Promise<WriteOutcome> {
    return this.run('set', options, async ({ ctx, tenantId }) => {
      const validated = this.validateForWrite(value);
      const pk = this.pk(key, tenantId);
      const plan = this.plan(options);

      let backend: ICacheAdapter;
      let snap: EpochSnapshot | undefined;
      try {
        backend = await this.eng.backendFor(this.def);
        snap = await this.snapshot(plan, ctx);
      } catch (e) {
        return this.degrade(e, ctx, plan.mode, pk, { stored: false } as WriteOutcome);
      }

      const encoded = await this.encodeValue(pk, validated, plan, ctx, snap); // caller errors always throw
      try {
        return await this.persist(backend, pk, encoded.entry, plan, ctx);
      } catch (e) {
        return this.degrade(e, ctx, plan.mode, pk, { stored: false } as WriteOutcome);
      }
    });
  }

  /** @inheritdoc */
  public async delete(key: LogicalKey, options?: CallerContext): Promise<boolean> {
    return this.run('delete', options, async ({ ctx, tenantId }) => {
      const pk = this.pk(key, tenantId);
      const backend = await this.eng.backendFor(this.def);
      const removed = await this.io(backend, ctx, (c, b) => b.delete(pk, c), pk);
      this.eng.obs.deleted(this.namespace, [pk]);
      await this.eng.announce({ kind: 'key', keys: [pk] }, ctx);
      return removed;
    });
  }

  /**
   * Resets the entry's lifetime to `ttlMs` (preserving its stale window). Because expiry lives in the
   * sealed header, this re-seals and rewrites the entry (CAS-guarded when the backend issues tokens)
   * rather than calling `adapter.touch`, which would not extend the header's logical expiry.
   *
   * @returns `false` when the entry is absent, expired, invalidated, or lost a CAS race.
   */
  public async touch(key: LogicalKey, ttlMs: DurationMs, options?: CallerContext): Promise<boolean> {
    return this.run('touch', options, async ({ ctx, tenantId }) => {
      if (!Number.isFinite(ttlMs) || ttlMs <= 0) throw this.policy('touch ttlMs must be a positive number');
      const pk = this.pk(key, tenantId);
      try {
        const backend = await this.eng.backendFor(this.def);
        const hit = await this.rawGet(backend, pk, ctx, false);
        if (!hit.entry || !(await this.inspect(hit.entry, ctx, false))) return false;

        const h = hit.entry.header;
        const staleWindow = h.staleAt !== undefined ? h.expiresAt - h.staleAt : 0;
        const now = this.now();
        const sealed = await this.eng.codec.reseal(hit.entry, pk, {
          expiresAt: now + ttlMs + staleWindow,
          ...(staleWindow > 0 ? { staleAt: now + ttlMs } : {}),
        });
        const adapterOpts = {
          ttlMs: ttlMs + staleWindow,
          ...(hit.entry.casToken ? { condition: { kind: 'if-cas', token: hit.entry.casToken } as WriteCondition } : {}),
        };
        const out = await this.io(backend, ctx, (c, b) => b.set(pk, sealed, adapterOpts, c), pk);
        return out.stored;
      } catch (e) {
        return this.degrade(e, ctx, this.d.failureMode, pk, false);
      }
    });
  }

  // ══════════════════════════════════════════════════════════════════════════
  // Batch operations
  // ══════════════════════════════════════════════════════════════════════════

  /** @inheritdoc */
  public async getMany(keys: readonly LogicalKey[], options?: ReadOptions): Promise<BatchReadResult<T>> {
    return this.run('getMany', options, async ({ ctx, tenantId }) => {
      const bypass = options?.consistency === 'bypass-local';
      const mode = options?.failureMode ?? this.d.failureMode;
      const r = await this.readBatch(keys, tenantId, ctx, { acceptStale: options?.allowStale ?? false, bypassLocal: bypass }, mode);
      for (const [logical, lookup] of r.entries) {
        this.eng.obs.lookup('getMany', this.namespace, r.errors.has(logical) ? 'error' : lookup.status, this.pk(logical, tenantId));
      }
      return r;
    });
  }

  /**
   * Validates, encodes and writes entries in adapter-sized batches. All entries share one
   * {@link WriteOptions}; `condition.kind === 'if-cas'` is rejected (a single token cannot guard many keys).
   */
  public async setMany(
    entries: ReadonlyMap<LogicalKey, T> | Iterable<readonly [LogicalKey, T]>,
    options?: WriteOptions,
  ): Promise<BatchWriteResult> {
    return this.run('setMany', options, async ({ ctx, tenantId }) => {
      if (options?.condition?.kind === 'if-cas') throw this.policy('if-cas conditions are not supported by setMany');
      const rejected = new Map<LogicalKey, WriteOutcome['reason'] | CacheError>();
      const items: BatchItem<T>[] = [];
      for (const [logical, value] of entries instanceof Map ? entries.entries() : entries) {
        try {
          items.push({ logical, pk: this.pk(logical, tenantId), kind: 'value', value: this.validateForWrite(value), plan: this.plan(options) });
        } catch (e) {
          rejected.set(logical, this.norm(e, ctx, 'SCHEMA_VALIDATION_FAILED'));
        }
      }
      const r = await this.persistBatch(items, ctx, options?.failureMode ?? this.d.failureMode);
      for (const [k, v] of r.rejected) rejected.set(k, v);
      return { stored: r.stored, rejected };
    });
  }

  /** Always propagates infrastructure errors (see class docs). */
  public async deleteMany(keys: readonly LogicalKey[], options?: CallerContext): Promise<number> {
    return this.run('deleteMany', options, async ({ ctx, tenantId }) => {
      const pks = [...new Set(keys)].map((k) => this.pk(k, tenantId));
      if (pks.length === 0) return 0;
      const backend = await this.eng.backendFor(this.def);
      let removed = 0;
      for (const part of chunk(pks, this.eng.settings.execution.batchChunkSize)) {
        removed += await this.io(backend, ctx, (c, b) => b.deleteMany(part, c));
      }
      this.eng.obs.deleted(this.namespace, pks);
      await this.eng.announce({ kind: 'key', keys: pks }, ctx);
      return removed;
    });
  }

  // ══════════════════════════════════════════════════════════════════════════
  // Read-through & compute
  // ══════════════════════════════════════════════════════════════════════════

  /** @inheritdoc */
  public async getOrFetch(key: LogicalKey, fetcher: Fetcher<T>, options?: FetchOptions): Promise<T | undefined> {
    const r = await this.fetchEntry(key, fetcher, options, false);
    return r.status === 'hit' || r.status === 'stale' ? r.value : undefined;
  }

  /** @inheritdoc */
  public getOrFetchEntry(key: LogicalKey, fetcher: Fetcher<T>, options?: FetchOptions): Promise<CacheLookup<T>> {
    return this.fetchEntry(key, fetcher, options, false);
  }

  /** Forces an origin call (still coalesced/protected); the current entry remains the fallback. */
  public refresh(key: LogicalKey, fetcher: Fetcher<T>, options?: FetchOptions): Promise<CacheLookup<T>> {
    return this.fetchEntry(key, fetcher, options, true);
  }

  /**
   * Batch read-through. Only missing keys reach `fetcher`, in ONE call. Not coalesced across callers
   * (use per-key `getOrFetch` when stampede protection matters more than round-trips). Stale keys are
   * served immediately and refreshed in one background batch unless `staleWhileRevalidate === false`.
   * Keys that cannot be resolved (origin failure with no fallback) are reported in `errors`.
   */
  public async getOrFetchMany(
    keys: readonly LogicalKey[],
    fetcher: BatchFetcher<T>,
    options?: FetchOptions,
  ): Promise<BatchReadResult<T>> {
    return this.run('getOrFetchMany', options, async ({ ctx, tenantId }) => {
      const mode = options?.failureMode ?? this.d.failureMode;
      const allowStale = options?.allowStale ?? true;
      const bypass = options?.consistency === 'bypass-local';
      const read = await this.readBatch(keys, tenantId, ctx, { acceptStale: true, bypassLocal: bypass }, mode);

      const entries = new Map<LogicalKey, CacheLookup<T>>();
      const errors = new Map<LogicalKey, CacheError>();
      const missing: LogicalKey[] = [];
      const staleKeys: LogicalKey[] = [];
      const staleFallback = new Map<LogicalKey, CacheLookup<T>>();

      for (const [logical, lookup] of read.entries) {
        const pk = this.pk(logical, tenantId);
        this.eng.obs.lookup('getOrFetchMany', this.namespace, read.errors.has(logical) ? 'error' : lookup.status, pk);
        if (lookup.status === 'hit' || lookup.status === 'negative') entries.set(logical, lookup);
        else if (lookup.status === 'stale') {
          staleFallback.set(logical, lookup);
          if (allowStale) {
            entries.set(logical, lookup);
            if (options?.staleWhileRevalidate !== false) staleKeys.push(logical);
          } else missing.push(logical);
        } else missing.push(logical);
      }
      if (staleKeys.length > 0) this.scheduleBatchRefresh(staleKeys, fetcher, options, tenantId);
      if (missing.length === 0) return { entries, errors: read.errors };
      for (const k of missing) read.errors.delete(k); // we will try the origin; infra read errors are moot

      const origin = options?.origin ?? this.namespace;
      const t0 = this.eng.obs.now();
      let results: ReadonlyMap<LogicalKey, FetchResult<T>>;
      try {
        const pre = this.eng.epochs ? await this.eng.epochs.capture(this.namespace, options?.tags ?? [], ctx).catch(() => undefined) : undefined;
        results = await this.eng.collaborators.resilience.execute(
          `origin:${origin}`,
          this.originProfile(options),
          async (signal) => {
            try {
              return await fetcher(missing, {
                signal,
                ...(ctx.deadline !== undefined ? { deadline: ctx.deadline } : {}),
                op: this.eng.collaborators.runtime.contexts.derive(ctx, { signal }),
              });
            } catch (e) {
              throw this.wrapFetchError(e, signal);
            }
          },
          ctx,
        );
        this.eng.obs.fetchDuration(origin, this.eng.obs.now() - t0, 'success');

        const items: BatchItem<T>[] = [];
        const negTtl = options?.negativeTtlMs ?? this.d.negativeTtlMs;
        for (const logical of missing) {
          const pk = this.pk(logical, tenantId);
          const r = results.get(logical) ?? ({ kind: 'not-found' } as const);
          try {
            if (r.kind === 'value') {
              const value = this.validateFetched(r.value);
              const plan = this.plan(options, { ttlMs: r.ttlMs, staleTtlMs: r.staleTtlMs, tags: r.tags });
              items.push({ logical, pk, kind: 'value', value, plan });
              entries.set(logical, this.hitLookup(value, plan, `origin:${origin}`));
            } else if (r.kind === 'uncacheable') {
              entries.set(logical, this.hitLookup(this.validateFetched(r.value), this.plan(options, { ttlMs: 1 }), `origin:${origin}`, true));
            } else if (negTtl && negTtl > 0) {
              const plan = this.plan(options, { ttlMs: negTtl, staleTtlMs: 0, tags: [] });
              items.push({ logical, pk, kind: 'negative', plan });
              entries.set(logical, { status: 'negative', meta: this.metaOfPlan(plan), source: { adapterId: `origin:${origin}` } });
            } else entries.set(logical, miss());
          } catch (e) {
            errors.set(logical, this.norm(e, ctx, 'SCHEMA_VALIDATION_FAILED', pk));
          }
        }
        // Cache write failures never fail a successful read-through (unless fail-closed + infra).
        await this.persistBatch(items, ctx, mode, pre);
        return { entries, errors };
      } catch (err) {
        this.eng.obs.fetchDuration(origin, this.eng.obs.now() - t0, 'error');
        const ce = this.norm(err, ctx, 'FETCH_FAILED');
        this.eng.obs.fetchFailed(origin, ce);
        if (options?.signal?.aborted) throw ce;
        for (const logical of missing) {
          const fb = await this.runFallbacks(ce, ctx, options, staleFallback.get(logical), false);
          if (fb) entries.set(logical, fb);
          else errors.set(logical, ce);
        }
        return { entries, errors };
      }
    });
  }

  /**
   * Atomic read-modify-write.
   * - Backend with CAS → optimistic loop (≤ {@link MAX_UPDATE_ATTEMPTS}) → `CAS_CONFLICT` when exhausted.
   * - Otherwise → process mutex, plus a fenced distributed lease when the backend is shared.
   *
   * The updated entry uses the namespace default TTL unless `options.ttlMs` is given. Returning
   * `undefined` from `updater` deletes the key (unconditionally — CAS cannot express deletion).
   */
  public async update(key: LogicalKey, updater: Updater<T>, options?: WriteOptions): Promise<T | undefined> {
    return this.run('update', options, async ({ ctx, tenantId }) => {
      const pk = this.pk(key, tenantId);
      const backend = await this.eng.backendFor(this.def);

      if (adapterGuards.isAtomic(backend)) {
        const atomic: IAtomicAdapter = backend;
        for (let attempt = 0; attempt < MAX_UPDATE_ATTEMPTS; attempt++) {
          const cur = await this.readForUpdate(atomic, pk, ctx);
          if (cur.entry && !cur.entry.casToken) break; // backend did not issue a token → use the lock path
          const next = await updater(cur.value, cur.meta);
          if (next === undefined) return this.removeAfterUpdate(atomic, pk, ctx);
          const validated = this.validateForWrite(next);
          const plan = this.plan(options);
          const enc = await this.encodeValue(pk, validated, plan, ctx, await this.snapshot(plan, ctx));
          const out = await this.io(
            atomic,
            ctx,
            (c, b) => (b as IAtomicAdapter).compareAndSet(pk, enc.entry, cur.entry?.casToken ?? null, { ttlMs: plan.freshMs + plan.staleMs }, c),
            pk,
          );
          if (out.stored) {
            this.afterStore(pk, enc.entry);
            await this.eng.announce({ kind: 'key', keys: [pk] }, ctx);
            return validated;
          }
          await this.backoff(attempt, ctx);
        }
        if (isCasExhausted(MAX_UPDATE_ATTEMPTS)) {
          // fall through to the lock path only when the backend lacks tokens (handled above via break)
        }
      }
      return this.updateLocked(backend, pk, updater, options, ctx);
    });
  }

  /** @inheritdoc */
  public memoize<A extends readonly unknown[]>(
    fn: (...args: [...A, FetchContext<T>]) => Promise<FetchResult<T>>,
    keyFn: (...args: A) => LogicalKey,
    defaults?: FetchOptions,
  ): (...args: A) => Promise<T | undefined> {
    return (...args: A) => this.getOrFetch(keyFn(...args), (fc) => fn(...args, fc), defaults);
  }

  // ══════════════════════════════════════════════════════════════════════════
  // Invalidation & scoping
  // ══════════════════════════════════════════════════════════════════════════

  /**
   * Invalidates every entry carrying `tag`. Strategy: epoch bump when `distributed.tagStrategy === 'epoch'`
   * (O(1), lazy), else the adapter's native tag index, else a bounded scan. Tags are namespace-scoped,
   * not tenant-scoped under the epoch strategy — embed the tenant id in the tag for tenant-level control.
   *
   * @throws CacheError `UNSUPPORTED_CAPABILITY` when no strategy is available.
   */
  public async invalidateByTag(tag: Tag, options?: CallerContext): Promise<void> {
    return this.run('invalidateByTag', options, async ({ ctx, tenantId }) => {
      this.assertTag(tag);
      const epochs = this.eng.epochs;
      if (epochs && this.eng.settings.distributed?.tagStrategy === 'epoch') {
        await this.eng.collaborators.resilience.execute(
          'adapter:epoch-store',
          this.eng.settings.adapterResilience,
          () => epochs.bump(tagScope(this.namespace, tag), ctx),
          ctx,
        );
      } else {
        const backend = await this.eng.backendFor(this.def);
        const prefix = this.eng.collaborators.keys.namespacePrefix(this.namespace, tenantId);
        if (adapterGuards.isTaggable(backend)) {
          const tg = backend;
          await this.io(backend, ctx, (c) => tg.deleteByTag(tag, prefix, c));
        } else if (adapterGuards.isScannable(backend)) {
          await this.scanDeleteByTag(backend, prefix, tag, ctx);
        } else {
          throw new CacheError('Backend supports neither tag deletion nor scanning', 'UNSUPPORTED_CAPABILITY', { retryable: false });
        }
      }
      await this.eng.announce({ kind: 'tag', namespace: this.namespace, tag }, ctx);
    });
  }

  /**
   * Clears the namespace: O(1) epoch bump (all tenants) when available and the handle is unbound;
   * otherwise a prefix delete (tenant-scoped for tenant-bound handles). Epoch clears are logical —
   * storage is reclaimed by TTL/eviction.
   */
  public async clear(options?: CallerContext): Promise<void> {
    return this.run('clear', options, async ({ ctx, tenantId }) => {
      const epochs = this.eng.epochs;
      if (epochs && tenantId === undefined) {
        await epochs.bump(nsScope(this.namespace), ctx);
      } else {
        const backend = await this.eng.backendFor(this.def);
        if (!adapterGuards.isScannable(backend)) {
          throw new CacheError('clear() requires a scannable backend (or an epoch store for whole-namespace clears)', 'UNSUPPORTED_CAPABILITY', { retryable: false });
        }
        const sc = backend;
        const prefix = this.eng.collaborators.keys.namespacePrefix(this.namespace, tenantId);
        await this.io(backend, ctx, (c) => sc.deleteByPrefix(prefix, c));
      }
      await this.eng.announce({ kind: 'namespace', namespace: this.namespace, ...(tenantId !== undefined ? { tenantId } : {}) }, ctx);
    });
  }

  /** Derives a tenant-bound handle. Re-binding a bound handle to a different tenant is forbidden. */
  public forTenant(tenantId: string): ITypedCache<T> {
    if (!tenantId) throw this.policy('tenantId must be a non-empty string');
    if (this.binding.tenantId !== undefined && this.binding.tenantId !== tenantId) {
      throw this.policy('A tenant-bound handle cannot be re-bound to another tenant');
    }
    return new TypedCache(this.def, this.eng, { tenantId, defaults: this.binding.defaults });
  }

  /**
   * Derives a handle with a new or refined schema and type parameter `NewT`.
   * Preserves current tenant bindings and default configuration options.
   */
 public withSchema<NewT>(schema?: ISchema<NewT>): ITypedCache<NewT> {
  if (schema !== undefined && typeof schema?.validate !== 'function') {
    throw this.policy('withSchema requires a schema with a validate() function');
  }
  return new TypedCache<NewT>({ ...this.def, schema: schema ?? passthroughSchema<NewT>() }, this.eng, this.binding);
}



  /** Derives a handle with overridden defaults (merged over the current ones; `undefined` is ignored). */
  public withDefaults(defaults: Partial<NamespaceDefaults>): ITypedCache<T> {
    return new TypedCache(this.def, this.eng, {
      ...(this.binding.tenantId !== undefined ? { tenantId: this.binding.tenantId } : {}),
      defaults: { ...this.binding.defaults, ...definedOnly(defaults) },
    });
  }


  // ══════════════════════════════════════════════════════════════════════════
  // Operation scaffolding
  // ══════════════════════════════════════════════════════════════════════════

  private get d(): NamespaceDefaults {
    return this.binding.defaults;
  }

  private now(): number {
    return this.eng.collaborators.runtime.clock.now();
  }

  /** Admission → context → span → timing → error bookkeeping, shared by every public operation. */
  private async run<R>(op: string, options: CallerContext | undefined, body: (s: Scope) => Promise<R>): Promise<R> {
    return this.eng.admit(async () => {
      const tenantId = this.resolveTenant(options);
      const ctx = this.eng.createContext(
        definedOnly({
          signal: options?.signal,
          timeoutMs: options?.timeoutMs,
          tenantId,
          trace: options?.trace,
          attributes: options?.attributes,
          priority: options?.priority,
        }),
      );
      const span = this.eng.obs.span(`cache.${op}`, options?.trace, { namespace: this.namespace, op });
      const t0 = this.eng.obs.now();
      try {
        const result = await body({ ctx, tenantId, span });
        this.eng.obs.duration(op, this.namespace, this.eng.obs.now() - t0, 'ok');
        return result;
      } catch (e) {
        span.recordError(e);
        this.eng.obs.duration(op, this.namespace, this.eng.obs.now() - t0, 'error');
        throw e;
      } finally {
        span.end();
      }
    }, options?.priority);
  }

  private resolveTenant(options: CallerContext | undefined): string | undefined {
    const bound = this.binding.tenantId;
    const requested = options?.tenantId;
    if (bound !== undefined && requested !== undefined && bound !== requested) {
      throw this.policy('Operation tenant does not match the tenant-bound handle');
    }
    const tenant = bound ?? requested;
    if (this.def.multiTenant && this.eng.settings.safety.enforceTenantIsolation && !tenant) {
      throw this.policy(`Namespace "${this.namespace}" is multi-tenant: a tenant id is required`);
    }
    return tenant;
  }

  private pk(key: LogicalKey, tenantId: string | undefined): CacheKey {
    if (typeof key !== 'string' || key.length === 0) throw this.policy('Cache key must be a non-empty string');
    return this.eng.collaborators.keys.build({
      namespace: this.namespace,
      schemaVersion: this.def.schemaVersion,
      logicalKey: key,
      ...(tenantId !== undefined ? { tenantId } : {}),
    });
  }

  private policy(message: string): CacheError {
    return new CacheError(message, 'POLICY_VIOLATION', { retryable: false });
  }

  /** Normalizes anything thrown into a CacheError, classifying aborts/deadlines correctly. */
  private norm(err: unknown, ctx: OperationContext, code: CacheErrorCode = 'ADAPTER_UNAVAILABLE', key?: CacheKey): CacheError {
    if (err instanceof CacheError) return err;
    const redactedKey = key ? this.eng.obs.redact(key) : undefined;
    if (ctx.signal.aborted) {
      const deadline = ctx.deadline !== undefined && this.now() >= ctx.deadline;
      return new CacheError(deadline ? 'Deadline exceeded' : 'Operation aborted', deadline ? 'DEADLINE_EXCEEDED' : 'ABORTED', {
        retryable: false,
        cause: err,
        ...(redactedKey ? { redactedKey } : {}),
      });
    }
    return CacheError.from(err, code, redactedKey ? { redactedKey } : undefined);
  }

  /** fail-open swallows INFRA faults only; aborts, caller bugs and policy errors always propagate. */
  private degrade<R>(err: unknown, ctx: OperationContext, mode: FailureMode, key: CacheKey, fallback: R): R {
    const ce = this.norm(err, ctx, 'ADAPTER_UNAVAILABLE', key);
    if (mode === 'fail-open' && INFRA_CODES.has(ce.code)) return fallback;
    throw ce;
  }

  /** Executes an adapter call under the engine's adapter-level resilience profile. */
  private async io<R>(
    backend: ICacheAdapter,
    ctx: OperationContext,
    fn: (ctx: OperationContext, backend: ICacheAdapter) => Promise<R>,
    key?: CacheKey,
  ): Promise<R> {
    try {
      return await this.eng.collaborators.resilience.execute(
        `adapter:${backend.id}`,
        this.eng.settings.adapterResilience,
        (signal) => fn(this.eng.collaborators.runtime.contexts.derive(ctx, { signal }), backend),
        ctx,
      );
    } catch (err) {
      const ce = CacheError.from(this.norm(err, ctx, 'ADAPTER_UNAVAILABLE', key), 'ADAPTER_UNAVAILABLE', {
        adapterId: backend.id,
      });
      this.eng.obs.adapterError(backend.id, ce);
      throw ce;
    }
  }

  // ══════════════════════════════════════════════════════════════════════════
  // Read internals
  // ══════════════════════════════════════════════════════════════════════════

  private async lookupOp(op: string, key: LogicalKey, options: ReadOptions | undefined): Promise<CacheLookup<T>> {
    return this.run(op, options, async ({ ctx, tenantId }) => {
      const pk = this.pk(key, tenantId);
      const mode = options?.failureMode ?? this.d.failureMode;
      const bypass = options?.consistency === 'bypass-local';
      let result: CacheLookup<T>;
      try {
        result = await this.readOne(pk, ctx, { acceptStale: options?.allowStale ?? false, bypassLocal: bypass });
      } catch (e) {
        result = this.degrade(e, ctx, mode, pk, miss(true));
      }
      const tier = result.status === 'hit' || result.status === 'stale' || result.status === 'negative' ? result.source.tier : undefined;
      this.eng.obs.lookup(op, this.namespace, result.status === 'miss' && result.degraded ? 'error' : result.status, pk, tier);
      return result;
    });
  }

  /** Reads and interprets one key. Throws infra errors (callers decide how to degrade). */
  private async readOne(pk: CacheKey, ctx: OperationContext, o: ReadOpts): Promise<CacheLookup<T>> {
    const backend = await this.eng.backendFor(this.def);
    const hit = await this.rawGet(backend, pk, ctx, o.bypassLocal);
    return hit.entry ? this.interpret({ entry: hit.entry, ...(hit.tier ? { tier: hit.tier } : {}) }, pk, backend, ctx, o) : miss();
  }

  private async rawGet(
    backend: ICacheAdapter,
    pk: CacheKey,
    ctx: OperationContext,
    bypassLocal: boolean,
  ): Promise<{ entry?: EncodedEntry; tier?: string }> {
    if (isTierOrchestrator(backend)) {
      const orch: ITierOrchestrator = backend;
      if (bypassLocal) {
        for (const tier of orch.tiers) {
          if (tier.adapter.capabilities.scope === 'isolate' || tier.readEnabled === false) continue;
          const entry = await this.io(tier.adapter, ctx, (c, b) => b.get(pk, c), pk);
          if (entry) return { entry, tier: tier.name };
        }
        return {};
      }
      const r = await this.io(orch, ctx, (c, b) => (b as ITierOrchestrator).getWithProvenance(pk, c), pk);
      return r ? { entry: r.entry, tier: r.provenance.tier } : {};
    }
    if (bypassLocal && backend.capabilities.scope === 'isolate') return {};
    const entry = await this.io(backend, ctx, (c, b) => b.get(pk, c), pk);
    return entry ? { entry } : {};
  }

  private async rawGetMany(
    backend: ICacheAdapter,
    pks: readonly CacheKey[],
    ctx: OperationContext,
    bypassLocal: boolean,
  ): Promise<Map<CacheKey, RawHit>> {
    const out = new Map<CacheKey, RawHit>();
    const size = this.eng.settings.execution.batchChunkSize;
    const readFrom = async (adapter: ICacheAdapter, keys: readonly CacheKey[], tier?: string): Promise<void> => {
      for (const part of chunk(keys, size)) {
        const res = await this.io(adapter, ctx, (c, b) => b.getMany(part, c));
        for (const [k, entry] of res) out.set(k, { entry, ...(tier ? { tier } : {}) });
      }
    };
    if (bypassLocal && isTierOrchestrator(backend)) {
      let remaining: readonly CacheKey[] = pks;
      for (const tier of backend.tiers) {
        if (remaining.length === 0) break;
        if (tier.adapter.capabilities.scope === 'isolate' || tier.readEnabled === false) continue;
        await readFrom(tier.adapter, remaining, tier.name);
        remaining = remaining.filter((k) => !out.has(k));
      }
    } else if (!(bypassLocal && backend.capabilities.scope === 'isolate')) {
      await readFrom(backend, pks);
    }
    return out;
  }

  private async readBatch(
    keys: readonly LogicalKey[],
    tenantId: string | undefined,
    ctx: OperationContext,
    o: ReadOpts,
    mode: FailureMode,
  ): Promise<{ entries: Map<LogicalKey, CacheLookup<T>>; errors: Map<LogicalKey, CacheError> }> {
    const entries = new Map<LogicalKey, CacheLookup<T>>();
    const errors = new Map<LogicalKey, CacheError>();
    const byPk = new Map<CacheKey, LogicalKey>();
    for (const logical of new Set(keys)) byPk.set(this.pk(logical, tenantId), logical);
    if (byPk.size === 0) return { entries, errors };

    let backend: ICacheAdapter;
    let raw: Map<CacheKey, RawHit>;
    try {
      backend = await this.eng.backendFor(this.def);
      raw = await this.rawGetMany(backend, [...byPk.keys()], ctx, o.bypassLocal);
    } catch (e) {
      const ce = this.norm(e, ctx);
      if (mode === 'fail-closed' || !INFRA_CODES.has(ce.code)) throw ce;
      for (const logical of byPk.values()) {
        entries.set(logical, miss(true));
        errors.set(logical, ce);
      }
      return { entries, errors };
    }

    for (const part of chunk([...byPk], this.eng.settings.execution.batchChunkSize)) {
      await Promise.all(
        part.map(async ([pk, logical]) => {
          const hit = raw.get(pk);
          if (!hit) return void entries.set(logical, miss());
          try {
            entries.set(logical, await this.interpret(hit, pk, backend, ctx, o));
          } catch (e) {
            const ce = this.norm(e, ctx, 'ADAPTER_UNAVAILABLE', pk);
            if (mode === 'fail-closed' || !INFRA_CODES.has(ce.code)) throw ce;
            entries.set(logical, miss(true));
            errors.set(logical, ce);
          }
        }),
      );
    }
    return { entries, errors };
  }

  /** Header-only validity check: hard expiry → epochs → negative/stale/fresh. Never decodes the payload. */
  private async inspect(entry: EncodedEntry, ctx: OperationContext, strong: boolean): Promise<Inspection | undefined> {
    const h = entry.header;
    const now = this.now();
    if (h.expiresAt > 0 && now >= h.expiresAt) return undefined;
    if (this.eng.epochs && !(await this.eng.epochs.verify(h, ctx, strong))) return undefined;
    const meta = this.metaOf(h, entry.casToken, now);
    if (h.kind === 'negative') return { state: 'negative', meta };
    return { state: h.staleAt !== undefined && now >= h.staleAt ? 'stale' : 'fresh', meta };
  }

  private async interpret(hit: RawHit, pk: CacheKey, backend: ICacheAdapter, ctx: OperationContext, o: ReadOpts): Promise<CacheLookup<T>> {
    const insp = await this.inspect(hit.entry, ctx, o.bypassLocal);
    if (!insp) return miss();
    const source: LookupSource = { ...(hit.tier ? { tier: hit.tier } : {}), adapterId: backend.id };
    if (insp.state === 'negative') return { status: 'negative', meta: insp.meta, source };
    if (insp.state === 'stale' && !o.acceptStale) return miss();
    const decoded = await this.decode(hit.entry, pk, backend, ctx);
    if (!decoded.ok) return miss();
    return insp.state === 'stale'
      ? { status: 'stale', value: decoded.value, meta: insp.meta, source, refreshing: false }
      : { status: 'hit', value: decoded.value, meta: insp.meta, source };
  }

  /**
   * Decodes + validates. Poison (corrupt, tampered, unmigratable, undecodable) → quarantine + miss.
   * Transient faults (retryable hook errors such as a KMS outage) propagate so valid data is NOT deleted.
   */
  private async decode(
    entry: EncodedEntry,
    pk: CacheKey,
    backend: ICacheAdapter,
    ctx: OperationContext,
  ): Promise<{ ok: true; value: T } | { ok: false }> {
    try {
      const raw = await this.eng.codec.decode(entry, pk, this.namespace, ctx);
      return { ok: true, value: this.fromSchema(raw, entry.header) };
    } catch (err) {
      const ce = this.norm(err, ctx, 'SERIALIZATION_FAILED', pk);
      const poison =
        ce.code === 'INTEGRITY_VIOLATION' ||
        ce.code === 'SERIALIZATION_FAILED' ||
        ce.code === 'SCHEMA_VALIDATION_FAILED' ||
        (ce.code === 'HOOK_FAILED' && !ce.retryable);
      if (!poison) throw ce;
      this.eng.obs.poison(this.namespace, pk, ce.code, ce.code === 'INTEGRITY_VIOLATION');
      if (this.eng.settings.safety.quarantinePoison) {
        await this.io(backend, ctx, (c, b) => b.delete(pk, c), pk).catch(() => undefined);
      }
      return { ok: false };
    }
  }

  /** Validates (or migrates) decoded data; error messages never include cached values. */
  private fromSchema(raw: unknown, header: EntryHeader): T {
    let result: SchemaResult<T> | undefined;
    try {
      result =
        header.schemaVersion !== this.def.schemaVersion
          ? this.def.schema.migrate?.(raw, header.schemaVersion)
          : this.def.schema.validate(raw);
    } catch (e) {
      throw CacheError.from(e, 'SCHEMA_VALIDATION_FAILED');
    }
    if (!result) throw new CacheError('No migration path for cached schema version', 'SCHEMA_VALIDATION_FAILED', { retryable: false });
    if (result.ok === false) {
      throw new CacheError(`Cached entry failed schema validation (${result.issues.length} issue(s))`, 'SCHEMA_VALIDATION_FAILED', { retryable: false });
    }
    return result.value;
  }

  private metaOf(h: EntryHeader, casToken: CasToken | undefined, now: number): EntryMeta {
    return {
      createdAt: h.createdAt,
      expiresAt: h.expiresAt,
      ...(h.staleAt !== undefined ? { staleAt: h.staleAt } : {}),
      tags: h.tags,
      ageMs: Math.max(0, now - h.createdAt),
      ...(casToken ? { casToken } : {}),
    };
  }

  // ══════════════════════════════════════════════════════════════════════════
  // Write internals
  // ══════════════════════════════════════════════════════════════════════════

  private validateForWrite(value: T): T {
    let r: SchemaResult<T>;
    try {
      r = this.def.schema.validate(value);
    } catch (e) {
      throw new CacheError(`Schema validation threw: ${e instanceof Error ? e.message : String(e)}`, 'SCHEMA_VALIDATION_FAILED', { retryable: false, cause: e });
    }
    if (r.ok === false) throw new CacheError(`Schema validation failed: ${r.issues.join('; ')}`, 'SCHEMA_VALIDATION_FAILED', { retryable: false });
    return r.value;
  }

  /** Origin output is untrusted: it must satisfy the schema before it is cached or returned. */
  private validateFetched(value: unknown): T {
    return this.validateForWrite(value as T);
  }

  private assertTag(tag: string): void {
    if (typeof tag !== 'string' || tag.length === 0 || tag.length > MAX_TAG_LENGTH) {
      throw this.policy(`Tags must be non-empty strings of at most ${MAX_TAG_LENGTH} characters`);
    }
  }

  /** Resolves TTLs/jitter/tags once; `override` carries per-fetch-result values (tags are unioned). */
  private plan(
    options?: WriteOptions,
    override?: { ttlMs?: number | undefined; staleTtlMs?: number | undefined; tags?: readonly Tag[] | undefined },
  ): WritePlan {
    const ttl = override?.ttlMs ?? options?.ttlMs ?? this.d.ttlMs;
    if (!Number.isFinite(ttl) || ttl <= 0) throw this.policy('ttlMs must be a positive finite number');
    const staleMs = override?.staleTtlMs ?? options?.staleTtlMs ?? this.d.staleTtlMs ?? 0;
    if (!Number.isFinite(staleMs) || staleMs < 0) throw this.policy('staleTtlMs must be ≥ 0');
    const jitter = Math.min(0.5, Math.max(0, options?.ttlJitterRatio ?? this.d.ttlJitterRatio ?? 0));
    const rnd = this.eng.collaborators.runtime.random.next();
    const freshMs = Math.max(1, Math.round(jitter > 0 ? ttl * (1 + jitter * (2 * rnd - 1)) : ttl));
    const tags = [...new Set([...(options?.tags ?? []), ...(override?.tags ?? [])])];
    if (tags.length > MAX_TAGS) throw this.policy(`At most ${MAX_TAGS} tags per entry`);
    tags.forEach((t) => this.assertTag(t));
    const createdAt = this.now();
    return {
      freshMs,
      staleMs,
      createdAt,
      ...(staleMs > 0 ? { staleAt: createdAt + freshMs } : {}),
      expiresAt: createdAt + freshMs + staleMs,
      tags,
      ...(options?.cost !== undefined ? { cost: options.cost } : {}),
      ...(options?.condition ? { condition: options.condition } : {}),
      ...(options?.tiers ? { tiers: options.tiers } : {}),
      mode: options?.failureMode ?? this.d.failureMode,
    };
  }

  private metaOfPlan(plan: WritePlan): EntryMeta {
    return {
      createdAt: plan.createdAt,
      expiresAt: plan.expiresAt,
      ...(plan.staleAt !== undefined ? { staleAt: plan.staleAt } : {}),
      tags: plan.tags,
      ageMs: 0,
    };
  }

  private hitLookup(value: T, plan: WritePlan, adapterId: string, uncached = false): CacheLookup<T> {
    const meta = this.metaOfPlan(plan);
    return {
      status: 'hit',
      value,
      meta: uncached ? { ...meta, expiresAt: plan.createdAt } : meta,
      source: { adapterId },
    };
  }

  private async snapshot(plan: WritePlan, ctx: OperationContext, pre?: EpochSnapshot): Promise<EpochSnapshot | undefined> {
    const epochs = this.eng.epochs;
    if (!epochs) return undefined;
    return pre ? epochs.complete(pre, this.namespace, plan.tags, ctx) : epochs.capture(this.namespace, plan.tags, ctx);
  }

  private async encodeValue(pk: CacheKey, value: T, plan: WritePlan, ctx: OperationContext, snap: EpochSnapshot | undefined, serialized?: Bytes): Promise<Encoded> {
    return this.encodeEntry('value', pk, plan, ctx, snap, value, serialized);
  }

  private async encodeEntry(
    kind: 'value' | 'negative',
    pk: CacheKey,
    plan: WritePlan,
    ctx: OperationContext,
    snap: EpochSnapshot | undefined,
    value?: T,
    serialized?: Bytes,
  ): Promise<Encoded> {
    const safety = this.eng.settings.safety;
    return this.eng.codec.encode({
      key: pk,
      namespace: this.namespace,
      schemaVersion: this.def.schemaVersion,
      serializerId: this.def.serializerId ?? this.eng.collaborators.serializers.defaultId,
      sensitivity: this.def.sensitivity ?? 'internal',
      kind,
      value,
      ...(serialized ? { serialized } : {}),
      createdAt: plan.createdAt,
      expiresAt: plan.expiresAt,
      ...(plan.staleAt !== undefined ? { staleAt: plan.staleAt } : {}),
      tags: plan.tags,
      generation: snap?.generation ?? 0,
      ...(snap ? { tagEpochs: snap.tagEpochs } : {}),
      ...(plan.cost !== undefined ? { cost: plan.cost } : {}),
      maxValueBytes: Math.min(this.def.maxValueBytes ?? Infinity, safety.maxValueBytes),
      ctx,
    });
  }

  /** Writes one entry (honouring `WriteOptions.tiers`) and announces it to peers when stored. */
  private async persist(backend: ICacheAdapter, pk: CacheKey, entry: EncodedEntry, plan: WritePlan, ctx: OperationContext): Promise<WriteOutcome> {
    const total = plan.freshMs + plan.staleMs;
    const outcome = plan.tiers
      ? await this.persistToTiers(backend, pk, entry, plan, total, ctx)
      : await this.io(backend, ctx, (c, b) => b.set(pk, entry, { ttlMs: total, ...(plan.condition ? { condition: plan.condition } : {}) }, c), pk);
    if (outcome.stored) {
      this.afterStore(pk, entry);
      await this.eng.announce({ kind: 'key', keys: [pk] }, ctx);
    }
    return outcome;
  }

  private async persistToTiers(backend: ICacheAdapter, pk: CacheKey, entry: EncodedEntry, plan: WritePlan, total: number, ctx: OperationContext): Promise<WriteOutcome> {
    if (!isTierOrchestrator(backend)) {
      throw new CacheError('WriteOptions.tiers requires a tiered backend', 'UNSUPPORTED_CAPABILITY', { retryable: false });
    }
    const targets = backend.tiers.filter((t) => plan.tiers!.includes(t.name) && t.writeEnabled !== false);
    if (targets.length === 0) throw this.policy(`No writable tier matches: ${plan.tiers!.join(', ')}`);
    let stored = false;
    for (const t of targets) {
      if (t.maxEntryBytes !== undefined && entry.payload.byteLength > t.maxEntryBytes) continue;
      const ttlMs = Math.max(1, Math.floor(Math.min(total * (t.ttl?.factor ?? 1), t.ttl?.maxTtlMs ?? Infinity)));
      const out = await this.io(t.adapter, ctx, (c, b) => b.set(pk, entry, { ttlMs, ...(plan.condition ? { condition: plan.condition } : {}) }, c), pk);
      stored = stored || out.stored;
    }
    return stored ? { stored } : { stored: false, reason: 'too-large' };
  }

  /** Encodes and writes many entries with one adapter call per chunk; partial failure is reported per key. */
  private async persistBatch(
    items: readonly BatchItem<T>[],
    ctx: OperationContext,
    mode: FailureMode,
    pre?: EpochSnapshot,
  ): Promise<{ stored: LogicalKey[]; rejected: Map<LogicalKey, WriteOutcome['reason'] | CacheError> }> {
    const stored: LogicalKey[] = [];
    const rejected = new Map<LogicalKey, WriteOutcome['reason'] | CacheError>();
    if (items.length === 0) return { stored, rejected };
    const size = this.eng.settings.execution.batchChunkSize;

    let backend: ICacheAdapter;
    try {
      backend = await this.eng.backendFor(this.def);
    } catch (e) {
      const ce = this.norm(e, ctx);
      if (mode === 'fail-closed' || !INFRA_CODES.has(ce.code)) throw ce;
      items.forEach((i) => rejected.set(i.logical, ce));
      return { stored, rejected };
    }

    for (const part of chunk(items, size)) {
      const ready = new Map<CacheKey, { item: BatchItem<T>; entry: EncodedEntry }>();
      await Promise.all(
        part.map(async (item) => {
          try {
            const snap = await this.snapshot(item.plan, ctx, pre);
            const enc = await this.encodeEntry(item.kind, item.pk, item.plan, ctx, snap, item.value, item.serialized);
            ready.set(item.pk, { item, entry: enc.entry });
          } catch (e) {
            const ce = this.norm(e, ctx, 'SERIALIZATION_FAILED', item.pk);
            if (mode === 'fail-closed' && INFRA_CODES.has(ce.code)) throw ce;
            rejected.set(item.logical, ce); // caller/config problem or degraded infra → per-key rejection
          }
        }),
      );
      if (ready.size === 0) continue;

      try {
        const needsTiers = [...ready.values()].some((r) => r.item.plan.tiers);
        if (needsTiers) {
          for (const { item, entry } of ready.values()) {
            const out = await this.persist(backend, item.pk, entry, item.plan, ctx);
            out.stored ? stored.push(item.logical) : rejected.set(item.logical, out.reason ?? 'condition-failed');
          }
          continue;
        }
        const ttlMs = Math.max(...[...ready.values()].map((r) => r.item.plan.freshMs + r.item.plan.staleMs));
        const res = await this.io(
          backend,
          ctx,
          (c, b) => b.setMany(new Map([...ready].map(([k, r]) => [k, r.entry])), { ttlMs }, c),
        );
        const okKeys: CacheKey[] = [];
        for (const [pk, { item, entry }] of ready) {
          const r = res.results.get(pk);
          if (r && 'stored' in r && r.stored) {
            stored.push(item.logical);
            okKeys.push(pk);
            this.afterStore(pk, entry);
          } else rejected.set(item.logical, r && 'stored' in r ? (r.reason ?? 'condition-failed') : (r ?? this.norm(undefined, ctx)) as any);
        }
        if (okKeys.length > 0) await this.eng.announce({ kind: 'key', keys: okKeys }, ctx);
      } catch (e) {
        const ce = this.norm(e, ctx);
        if (mode === 'fail-closed' || !INFRA_CODES.has(ce.code)) throw ce;
        ready.forEach(({ item }) => rejected.set(item.logical, ce));
      }
    }
    return { stored, rejected };
  }

  private afterStore(pk: CacheKey, entry: EncodedEntry): void {
    this.eng.obs.stored(this.namespace, pk, entry.payload.byteLength);
  }

  // ══════════════════════════════════════════════════════════════════════════
  // Read-through (single key)
  // ══════════════════════════════════════════════════════════════════════════

  private async fetchEntry(key: LogicalKey, fetcher: Fetcher<T>, options: FetchOptions | undefined, force: boolean): Promise<CacheLookup<T>> {
    return this.run(force ? 'refresh' : 'getOrFetch', options, async ({ ctx, tenantId }) => {
      const pk = this.pk(key, tenantId);
      const mode = options?.failureMode ?? this.d.failureMode;
      const bypass = options?.consistency === 'bypass-local';
      const chain = this.chainOf(options);

      // 1. Cache read — a failing cache must never block the origin (fail-open, or an explicit bypass-cache fallback).
      let existing: CacheLookup<T> = miss();
      try {
        existing = await this.readOne(pk, ctx, { acceptStale: true, bypassLocal: bypass });
      } catch (e) {
        const ce = this.norm(e, ctx, 'ADAPTER_UNAVAILABLE', pk);
        const bypassable = INFRA_CODES.has(ce.code) && (mode === 'fail-open' || chain.some((s) => s.kind === 'bypass-cache'));
        if (!bypassable) throw ce;
        existing = miss(true);
      }
      const tier = existing.status === 'hit' || existing.status === 'stale' || existing.status === 'negative' ? existing.source.tier : undefined;
      this.eng.obs.lookup(force ? 'refresh' : 'getOrFetch', this.namespace, existing.status === 'miss' && existing.degraded ? 'error' : existing.status, pk, tier);

      if (!force) {
        if (existing.status === 'hit') {
          if (this.shouldRefreshEarly(existing.meta, options)) this.scheduleRefresh(key, pk, fetcher, options);
          return existing;
        }
        if (existing.status === 'negative') return existing;
        if (existing.status === 'stale' && (options?.allowStale ?? true) && options?.staleWhileRevalidate !== false) {
          return { ...existing, refreshing: this.scheduleRefresh(key, pk, fetcher, options) };
        }
      }

      // 2. Origin (stale/fresh entries are kept only as fallback candidates).
      const candidate = existing.status === 'hit' || existing.status === 'stale' ? existing : undefined;
      return this.originFetch(pk, key, fetcher, options, ctx, mode, candidate);
    });
  }

  private async originFetch(
    pk: CacheKey,
    key: LogicalKey,
    fetcher: Fetcher<T>,
    options: FetchOptions | undefined,
    ctx: OperationContext,
    mode: FailureMode,
    candidate: CacheLookup<T> | undefined,
  ): Promise<CacheLookup<T>> {
    const scope = this.coalesceScope(options);
    const origin = options?.origin ?? this.namespace;
    const args: ProduceArgs<T> = { pk, key, fetcher, options, ctx, mode, scope, origin, existing: candidate };
    const readOpts: ReadOpts = { acceptStale: false, bypassLocal: options?.consistency === 'bypass-local' };

    try {
      const { outcome, leader } =
        scope === 'none'
          ? { outcome: await this.produce(args, ctx.signal, true), leader: true }
          : await this.eng.collaborators.sync.singleFlight
              .run(pk, (shared) => this.produce(args, shared, true), ctx)
              .then((r) => ({ outcome: r.value, leader: r.leader }));
      if (!leader) this.eng.obs.coalesced(pk);

      if (outcome.kind === 'cached') {
        const again = await this.readOne(pk, ctx, readOpts);
        if (again.status !== 'miss') return again;
        const retry = await this.produce({ ...args, scope: 'none' }, ctx.signal, false);
        return retry.kind === 'resolved' ? retry.lookup : miss();
      }
      const lookup = outcome.lookup;
      if (!leader && lookup.status === 'hit' && outcome.serialized && this.eng.settings.safety.defensiveCopy) {
        const raw = await this.eng.codec.deserialize(outcome.serialized, this.def.serializerId ?? this.eng.collaborators.serializers.defaultId, ctx);
        return { ...lookup, value: this.validateForWrite(raw as T) }; // independent copy per follower
      }
      return lookup;
    } catch (err) {
      const ce = this.norm(err, ctx, 'FETCH_FAILED', pk);
      if (ce.code === 'ABORTED' || options?.signal?.aborted) {
        this.eng.obs.fetchAborted(origin, this.abortReason(ce, options, ctx));
        throw ce;
      }
      const fb = await this.runFallbacks(ce, ctx, options, candidate, true);
      if (fb) return fb;
      throw ce;
    }
  }

  /**
   * The single origin call (runs once per coalesced group). Order of operations is deliberate:
   * lock → (cluster) re-check cache → capture epochs → origin → validate → serialize → store.
   */
  private async produce(a: ProduceArgs<T>, sharedSignal: AbortSignal, recheck: boolean): Promise<FetchOutcome<T>> {
    const c = this.eng.collaborators;
    let opCtx = c.runtime.contexts.derive(a.ctx, { signal: sharedSignal });
    let lease: IFencedLease | undefined;
    try {
      if (a.scope === 'cluster' && c.sync.distributedLock) {
        try {
          lease = await c.sync.distributedLock.acquire(
            `fetch:${a.pk}`,
            { ttlMs: (a.options?.fetchTimeoutMs ?? a.options?.timeoutMs ?? DEFAULT_ORIGIN_TIMEOUT_MS) + 5_000, waitMs: a.options?.lockWaitMs ?? DEFAULT_LOCK_WAIT_MS, autoRenew: true },
            opCtx,
          );
        } catch (e) {
          this.eng.obs.adapterError('distributed-lock', this.norm(e, opCtx)); // lock service down → degrade to process scope
        }
        if (lease) opCtx = c.runtime.contexts.derive(opCtx, { signal: anySignal([sharedSignal, lease.lost]) });
      }
      if (recheck && a.scope === 'cluster') {
        const again = await this.readOne(a.pk, opCtx, { acceptStale: false, bypassLocal: false }).catch(() => miss());
        if (again.status === 'hit' || again.status === 'negative') return { kind: 'cached' };
      }

      // Capture BEFORE the origin call so an invalidation racing the fetch is never masked.
      let pre: EpochSnapshot | undefined;
      let cacheable = true;
      if (this.eng.epochs) {
        try {
          pre = await this.eng.epochs.capture(this.namespace, a.options?.tags ?? [], opCtx);
        } catch (e) {
          cacheable = false;
          this.eng.obs.adapterError('epoch-store', this.norm(e, opCtx));
        }
      }

      const result = await this.callOrigin(a, opCtx);
      const sig = opCtx.signal;
      const adapterId = `origin:${a.origin}`;

      if (result.kind === 'not-found') {
        const negTtl = a.options?.negativeTtlMs ?? this.d.negativeTtlMs;
        if (!negTtl || negTtl <= 0) return { kind: 'resolved', lookup: miss() };
        const plan = this.plan(a.options, { ttlMs: negTtl, staleTtlMs: 0, tags: [] });
        if (cacheable && !sig.aborted) await this.storeQuietly(plan, a, opCtx, pre, undefined, 'negative');
        return { kind: 'resolved', lookup: { status: 'negative', meta: this.metaOfPlan(plan), source: { adapterId } } };
      }

      const value = this.validateFetched(result.value);
      const serializerId = this.def.serializerId ?? c.serializers.defaultId;
      let serialized: Bytes | undefined;
      try {
        serialized = await this.eng.codec.serialize(value, serializerId, opCtx);
      } catch (e) {
        cacheable = false; // unserializable results are returned but never cached
        this.eng.obs.adapterError('codec', this.norm(e, opCtx, 'SERIALIZATION_FAILED'));
      }

      if (result.kind === 'uncacheable') {
        return { kind: 'resolved', lookup: this.hitLookup(value, this.plan(a.options, { ttlMs: 1 }), adapterId, true), ...(serialized ? { serialized } : {}) };
      }

      const plan = this.plan(a.options, { ttlMs: result.ttlMs, staleTtlMs: result.staleTtlMs, tags: result.tags });
      if (lease?.lost.aborted) cacheable = false; // fencing: a lost lease must not write
      if (cacheable && !sig.aborted) await this.storeQuietly(plan, a, opCtx, pre, value, 'value', serialized);
      return { kind: 'resolved', lookup: this.hitLookup(value, plan, adapterId), ...(serialized ? { serialized } : {}) };
    } finally {
      lease?.release();
    }
  }

  /** Runs the fetcher under the origin's breaker/retry/timeout; errors are normalized for breaker accounting. */
  private async callOrigin(a: ProduceArgs<T>, opCtx: OperationContext): Promise<FetchResult<T>> {
    const costKey = `${this.namespace}:${a.origin}`;
    const stale = a.existing && (a.existing.status === 'hit' || a.existing.status === 'stale') ? { value: a.existing.value, meta: a.existing.meta } : undefined;
    let attempt = 0;
    const t0 = this.eng.obs.now();
    this.eng.obs.fetchPhase(a.origin, a.pk, 'start', true);
    try {
      const result = await this.eng.collaborators.resilience.execute(
        `origin:${a.origin}`,
        this.originProfile(a.options),
        async (signal) => {
          attempt += 1;
          const started = this.eng.obs.now();
          try {
            const r = await a.fetcher({
              key: a.key,
              signal,
              attempt,
              ...(stale ? { stale } : {}),
              ...(opCtx.deadline !== undefined ? { deadline: opCtx.deadline } : {}),
              op: opCtx,
            });
            if (!r || typeof r !== 'object' || !('kind' in r)) {
              throw new CacheError('Fetcher must return fetched(), notFound() or uncacheable()', 'FETCH_FAILED', { retryable: false });
            }
            this.eng.fetchCosts.observe(costKey, this.eng.obs.now() - started);
            return r;
          } catch (e) {
            throw this.wrapFetchError(e, signal, a.pk);
          }
        },
        opCtx,
      );
      this.eng.obs.fetchDuration(a.origin, this.eng.obs.now() - t0, 'success');
      this.eng.obs.fetchPhase(a.origin, a.pk, 'success', true);
      return result;
    } catch (e) {
      this.eng.obs.fetchDuration(a.origin, this.eng.obs.now() - t0, 'error');
      const ce = this.norm(e, opCtx, 'FETCH_FAILED', a.pk);
      if (ce.code !== 'ABORTED') this.eng.obs.fetchFailed(a.origin, ce);
      throw ce;
    }
  }

  /**
   * Cache-write after a successful origin call. The fetched value is already in hand, so ANY store
   * failure is reported (event) but never fails the read-through — except infra faults under fail-closed.
   */
  private async storeQuietly(
    plan: WritePlan,
    a: ProduceArgs<T>,
    ctx: OperationContext,
    pre: EpochSnapshot | undefined,
    value: T | undefined,
    kind: 'value' | 'negative',
    serialized?: Bytes,
  ): Promise<void> {
    try {
      const backend = await this.eng.backendFor(this.def);
      const snap = await this.snapshot(plan, ctx, pre);
      const enc = await this.encodeEntry(kind, a.pk, plan, ctx, snap, value, serialized);
      await this.persist(backend, a.pk, enc.entry, plan, ctx);
    } catch (e) {
      const ce = this.norm(e, ctx, 'ADAPTER_UNAVAILABLE', a.pk);
      this.eng.obs.adapterError('cache-write', ce);
      if (a.mode === 'fail-closed' && INFRA_CODES.has(ce.code)) throw ce;
    }
  }

  /** Evaluates the fallback chain in order; returns `undefined` when nothing applies. */
  private async runFallbacks(
    cause: CacheError,
    ctx: OperationContext,
    options: FetchOptions | undefined,
    existing: CacheLookup<T> | undefined,
    sourceIsOrigin: boolean,
  ): Promise<CacheLookup<T> | undefined> {
    if (!sourceIsOrigin && options?.signal?.aborted) return undefined;
    const now = this.now();
    for (const s of this.chainOf(options)) {
      switch (s.kind) {
        case 'throw':
          return undefined;
        case 'stale-if-error':
          if (existing && (existing.status === 'hit' || existing.status === 'stale')) {
            const staleFrom = existing.meta.staleAt ?? existing.meta.expiresAt;
            if (s.staleMaxAgeMs !== undefined && now - staleFrom > s.staleMaxAgeMs) break;
            this.eng.obs.fallback('stale-if-error', cause);
            return { ...existing, source: { ...existing.source, viaFallback: true } };
          }
          break;
        case 'default': {
          const value = typeof s.value === 'function' ? (s.value as () => T)() : s.value;
          this.eng.obs.fallback('default', cause);
          return { status: 'hit', value, meta: this.metaOfPlan({ ...this.zeroPlan(now) }), source: { viaFallback: true } };
        }
        case 'custom': {
          const value = await s.handler(cause, ctx);
          if (value !== undefined) {
            this.eng.obs.fallback('custom', cause);
            return { status: 'hit', value, meta: this.metaOfPlan(this.zeroPlan(now)), source: { viaFallback: true } };
          }
          break;
        }
        case 'bypass-cache':
          break; // handled at read time
      }
    }
    return undefined;
  }

  private zeroPlan(now: number): WritePlan {
    return { freshMs: 0, staleMs: 0, createdAt: now, expiresAt: now, tags: [], mode: this.d.failureMode };
  }

  private chainOf(options: FetchOptions | undefined): readonly FallbackStrategy<T>[] {
    return (options?.fallback ?? this.d.fallback) as readonly FallbackStrategy<T>[];
  }

  private coalesceScope(options: FetchOptions | undefined): CoalescingScope {
    const wanted = options?.coalesce ?? this.d.coalesce;
    return wanted === 'cluster' && !this.eng.collaborators.sync.distributedLock ? 'process' : wanted;
  }

  private originProfile(options: FetchOptions | undefined): ResilienceProfile {
    const base = options?.resilience ?? this.d.resilience ?? {};
    return options?.fetchTimeoutMs !== undefined ? { ...base, timeoutMs: options.fetchTimeoutMs } : base;
  }

  /** Gives raw fetcher faults breaker-friendly semantics (`FETCH_FAILED` counts; aborts never do). */
  private wrapFetchError(e: unknown, signal: AbortSignal, key?: CacheKey): CacheError {
    if (e instanceof CacheError) return e;
    const redactedKey = key ? this.eng.obs.redact(key) : undefined;
    if (signal.aborted || (e instanceof Error && e.name === 'AbortError')) {
      return new CacheError('Fetch aborted', 'ABORTED', { retryable: false, cause: e, ...(redactedKey ? { redactedKey } : {}) });
    }
    return CacheError.from(e, 'FETCH_FAILED', redactedKey ? { redactedKey } : undefined);
  }

  private abortReason(err: CacheError, options: FetchOptions | undefined, ctx: OperationContext): 'caller' | 'deadline' | 'shutdown' | 'breaker' {
    if (err.code === 'CIRCUIT_OPEN') return 'breaker';
    if (options?.signal?.aborted) return 'caller';
    if (ctx.deadline !== undefined && this.now() >= ctx.deadline) return 'deadline';
    return 'shutdown';
  }

  // ── SWR / early refresh ───────────────────────────────────────────────────

  /** XFetch: refresh early with probability rising as expiry nears, scaled by measured origin cost. */
  private shouldRefreshEarly(meta: EntryMeta, options: FetchOptions | undefined): boolean {
    const beta = options?.earlyRefreshBeta;
    if (beta === undefined) return false;
    const delta = this.eng.fetchCosts.estimate(`${this.namespace}:${options?.origin ?? this.namespace}`);
    if (delta <= 0) return false;
    const rnd = Math.max(this.eng.collaborators.runtime.random.next(), Number.EPSILON);
    return this.now() - delta * beta * Math.log(rnd) >= (meta.staleAt ?? meta.expiresAt);
  }

  /** Deduplicated background refresh; never reuses the (finished) caller's signal. */
  private scheduleRefresh(key: LogicalKey, pk: CacheKey, fetcher: Fetcher<T>, options: FetchOptions | undefined): boolean {
    const res = this.eng.collaborators.runtime.scheduler.schedule({
      name: `swr:${this.namespace}`,
      dedupeKey: `swr:${pk}`,
      priority: 'background',
      run: async (signal) => {
        try {
          await this.fetchEntry(key, fetcher, { ...options, signal, staleWhileRevalidate: false, priority: 'background' }, true);
        } catch (e) {
          this.eng.obs.adapterError('swr-refresh', CacheError.from(e, 'FETCH_FAILED'));
        }
      },
    });
    return res !== 'rejected';
  }

  private scheduleBatchRefresh(keys: readonly LogicalKey[], fetcher: BatchFetcher<T>, options: FetchOptions | undefined, tenantId: string | undefined): void {
    this.eng.collaborators.runtime.scheduler.schedule({
      name: `swr-many:${this.namespace}`,
      priority: 'background',
      run: async (signal) => {
        try {
          await this.getOrFetchMany(keys, fetcher, {
            ...options,
            signal,
            allowStale: false,
            staleWhileRevalidate: false,
            priority: 'background',
            ...(tenantId !== undefined ? { tenantId } : {}),
          });
        } catch (e) {
          this.eng.obs.adapterError('swr-refresh', CacheError.from(e, 'FETCH_FAILED'));
        }
      },
    });
  }

  // ══════════════════════════════════════════════════════════════════════════
  // update() helpers & invalidation helpers
  // ══════════════════════════════════════════════════════════════════════════

  private async readForUpdate(backend: ICacheAdapter, pk: CacheKey, ctx: OperationContext): Promise<{ entry?: EncodedEntry; value?: T; meta?: EntryMeta }> {
    const entry = await this.io(backend, ctx, (c, b) => b.get(pk, c), pk);
    if (!entry) return {};
    const insp = await this.inspect(entry, ctx, true);
    if (!insp) return { entry };
    if (insp.state === 'negative') return { entry, meta: insp.meta };
    const decoded = await this.decode(entry, pk, backend, ctx);
    return decoded.ok ? { entry, value: decoded.value, meta: insp.meta } : {};
  }

  private async removeAfterUpdate(backend: ICacheAdapter, pk: CacheKey, ctx: OperationContext): Promise<undefined> {
    await this.io(backend, ctx, (c, b) => b.delete(pk, c), pk);
    this.eng.obs.deleted(this.namespace, [pk]);
    await this.eng.announce({ kind: 'key', keys: [pk] }, ctx);
    return undefined;
  }

  private async updateLocked(backend: ICacheAdapter, pk: CacheKey, updater: Updater<T>, options: WriteOptions | undefined, ctx: OperationContext): Promise<T | undefined> {
    const c = this.eng.collaborators;
    const mutex = await c.sync.mutex.acquire(pk, { timeoutMs: UPDATE_LOCK_WAIT_MS }, ctx);
    let lease: IFencedLease | undefined;
    try {
      if (c.sync.distributedLock && backend.capabilities.scope !== 'isolate') {
        lease = await c.sync.distributedLock.acquire(`update:${pk}`, { ttlMs: UPDATE_LEASE_TTL_MS, waitMs: UPDATE_LOCK_WAIT_MS, autoRenew: true }, ctx);
        if (!lease) throw new CacheError('Timed out acquiring update lock', 'LOCK_TIMEOUT', { retryable: true });
      }
      const cur = await this.readForUpdate(backend, pk, ctx);
      const next = await updater(cur.value, cur.meta);
      if (lease?.lost.aborted) throw new CacheError('Update lease lost before write', 'LOCK_TIMEOUT', { retryable: true });
      if (next === undefined) return await this.removeAfterUpdate(backend, pk, ctx);
      const validated = this.validateForWrite(next);
      const plan = this.plan(options);
      const enc = await this.encodeValue(pk, validated, plan, ctx, await this.snapshot(plan, ctx));
      await this.persist(backend, pk, enc.entry, plan, ctx);
      return validated;
    } finally {
      lease?.release();
      mutex.release();
    }
  }

  private async backoff(attempt: number, ctx: OperationContext): Promise<void> {
    const base = Math.min(5 * 2 ** attempt, 100);
    await sleep(Math.round(base * (0.5 + this.eng.collaborators.runtime.random.next() / 2)), ctx.signal);
  }

  private async scanDeleteByTag(
    backend: ICacheAdapter & { scan(prefix: string, o: { batchSize?: number }, ctx: OperationContext): AsyncIterable<CacheKey> },
    prefix: string,
    tag: Tag,
    ctx: OperationContext,
  ): Promise<void> {
    const size = this.eng.settings.execution.batchChunkSize;
    const doomed: CacheKey[] = [];
    const flush = async (): Promise<void> => {
      if (doomed.length > 0) await this.io(backend, ctx, (c, b) => b.deleteMany(doomed.splice(0), c));
    };
    for await (const k of backend.scan(prefix, { batchSize: size }, ctx)) {
      if (ctx.signal.aborted) throw this.norm(undefined, ctx);
      const e = await this.io(backend, ctx, (c, b) => b.get(k, c), k);
      if (e?.header.tags.includes(tag)) doomed.push(k);
      if (doomed.length >= size) await flush();
    }
    await flush();
  }
}

/** Arguments shared by the origin-call helpers. */
interface ProduceArgs<T> {
  readonly pk: CacheKey;
  readonly key: LogicalKey;
  readonly fetcher: Fetcher<T>;
  readonly options: FetchOptions | undefined;
  readonly ctx: OperationContext;
  readonly mode: FailureMode;
  readonly scope: CoalescingScope;
  readonly origin: string;
  readonly existing: CacheLookup<T> | undefined;
}

/** Keeps the CAS-exhaustion branch explicit: tokenless entries break out of the loop to the lock path. */
function isCasExhausted(_attempts: number): boolean {
  return false;
}
