
// src/types/shared.types.ts

/**
 * @packageDocumentation
 *
 * # Enterprise Object Cache Engine — Architectural Blueprint
 *
 * **This file is a DESIGN, not an implementation.** It contains only contracts
 * (interfaces, types, declared factories) and the rules every implementation
 * must obey. Nothing here executes.
 *
 * ## 1. Architecture at a glance
 *
 * ```text
 *  ┌────────────────────────────── Consumer code ───────────────────────────────┐
 *  │   ITypedCache<T>  (namespace-bound, schema-validated, strongly typed)       │
 *  └───────────────────────────────────┬─────────────────────────────────────────┘
 *                                      │
 *  ┌───────────────────────────────────▼─────────────────────────────────────────┐
 *  │ ICacheEngine  — the CONTROLLER (only layer consumers touch)                  │
 *  │                                                                              │
 *  │  KeyStrategy → Schema → Serializer → Hook chain → Resilience → Sync → Tier   │
 *  │       │            │         │            │            │         │      │    │
 *  │   tenant-safe   type-safe   bytes     compress/      breaker/   single-  L1/L2 │
 *  │   physical key  validation  codec     encrypt/HMAC   retry/     flight/        │
 *  │                                                      timeout    locks          │
 *  │  Cross-cutting: Telemetry · Fallback · Eviction/Invalidation · Runtime        │
 *  └───────────────────────────────────┬─────────────────────────────────────────┘
 *                                      │  EncodedEntry (bytes + header ONLY)
 *  ┌───────────────────────────────────▼─────────────────────────────────────────┐
 *  │ ICacheAdapter  — the STRATEGY (Memory · Redis · Memcached · S3 · SQL · ...)  │
 *  │ ITierOrchestrator — a COMPOSITE adapter: L1 ▸ L2 ▸ L3 with tier policies     │
 *  └──────────────────────────────────────────────────────────────────────────────┘
 * ```
 *
 * ## 2. Core design decisions (ADR summary)
 *
 * | # | Decision | Rationale |
 * |---|----------|-----------|
 * | 1 | **Adapters are dumb, byte-level, and typed-agnostic.** They never see `T`. | Serialization, validation, encryption belong to the engine so *every* backend gets identical safety guarantees. Adapters stay tiny and swappable. |
 * | 2 | **Engine = controller; adapter = strategy; tiering = composite adapter.** | Adapter pattern keeps backends replaceable; `ITierOrchestrator extends ICacheAdapter` means a hybrid cache is just another adapter. |
 * | 3 | **Every stored value is wrapped in a self-describing envelope** (`EntryHeader`). | Reads can always decode old data after config changes (key rotation, new serializer, schema bump). |
 * | 4 | **Hooks are ordered byte transforms recorded in the header.** | Encryption/compression can be added, rotated or removed without invalidating the whole cache. |
 * | 5 | **Concurrency is modelled at three scopes**: in-process (single-flight, keyed mutex), cross-process (CAS / generations), cluster (fenced distributed locks). | JavaScript is single-threaded per isolate, but real deployments have worker_threads, cluster forks and many pods. "Thread-safe" means *race-free across all three*. |
 * | 6 | **Caller aborts ≠ origin failure.** Breakers only count genuine origin faults. | Prevents impatient clients from tripping circuits that protect shared origins. |
 * | 7 | **Cache failures degrade, they don't cascade.** Default `fail-open` with stale-if-error. | A cache is an optimisation; an outage of it must not become an outage of the product. |
 * | 8 | **Invalidation is first-class and distributed** (bus + epochs + reconciliation). | Local L1 caches on N nodes are the #1 source of stale-data incidents. |
 * | 9 | **Everything observable, nothing leaks.** Keys are redacted, cardinality is bounded. | Telemetry must be safe to ship to third-party vendors. |
 *
 * ## 3. Canonical request paths
 *
 * **Read path (`getOrFetch`)**
 * ```text
 *  build key → [tier L1 read] hit & fresh ───────────────────────────► decode → return
 *                 │ miss/stale                                           ▲
 *                 ▼                                                      │ promote
 *              [tier L2 read] hit ───────────────────────────────────────┘
 *                 │ miss
 *                 ▼
 *   single-flight(key) ─ leader? ──► breaker(origin) ► retry ► timeout ► fetcher(signal)
 *        │  follower: await leader (ref-counted abort)        │ error
 *        ▼                                                    ▼
 *   validate ► serialize ► hooks.onWrite ► tiers.write     fallback (stale-if-error / default / throw)
 * ```
 *
 * **Write path (`set`)**
 * ```text
 *  validate(schema) → serialize → hooks.onWrite (asc priority) → seal header (integrity)
 *      → resilience(adapter) → tier write policy (through/back/around) → publish invalidation
 * ```
 *
 * **Decode path** is the exact reverse: verify integrity → `hooks.onRead` (desc priority,
 * resolved from the *header's* hook chain) → deserialize → schema migrate/validate.
 * Any failure on this path = **poison entry** → quarantine (delete + event) and treat as a miss.
 */

// ════════════════════════════════════════════════════════════════════════════
// §1  PRIMITIVES
// ════════════════════════════════════════════════════════════════════════════

declare const __brand: unique symbol;

/** Nominal ("branded") typing helper so physical keys can't be mixed with raw strings. */
export type Brand<T, B extends string> = T & { readonly [__brand]: B };

/** Value that may or may not be a Promise. */
export type Awaitable<T> = T | Promise<T>;

/** Raw binary payload. The only data type adapters ever handle. */
export type Bytes = Uint8Array;

/** Duration in milliseconds. All durations in this API are milliseconds. */
export type DurationMs = number;

/** Absolute epoch time in milliseconds (from {@link IClock.now}, never `Date.now()` directly). */
export type EpochMs = number;

/** Caller-supplied key, unique within a namespace. Never sent to an adapter as-is. */
export type LogicalKey = string;

/**
 * Fully-qualified key produced by {@link IKeyStrategy}.
 * Contains tenant, namespace, schema version and (optionally) a hash. This is the
 * ONLY key form that adapters, hooks and the invalidation bus see.
 */
export type CacheKey = Brand<string, 'CacheKey'>;

/** Invalidation label. Entries may carry many tags. */
export type Tag = string;

/** Opaque optimistic-concurrency token returned by adapters that support CAS. */
export type CasToken = Brand<string, 'CasToken'>;

/** Removes a registered listener. Idempotent. */
export type Unsubscribe = () => void;

/** Sensitivity classification; drives {@link DataSafetyPolicy.requiredHooksBySensitivity}. */
export type DataSensitivity = 'public' | 'internal' | 'confidential' | 'restricted';

/** Controls what the engine does when the caching infrastructure itself fails. */
export type FailureMode =
  /** Swallow infra errors, report a miss/degraded result, keep serving. (default) */
  | 'fail-open'
  /** Surface infra errors to the caller. Use when serving stale/missing data is unsafe. */
  | 'fail-closed';

// ════════════════════════════════════════════════════════════════════════════
// §2  ERROR MODEL
// ════════════════════════════════════════════════════════════════════════════

/**
 * Stable, machine-readable error codes. Implementations MUST NOT throw bare
 * `Error`s across the public boundary; they throw {@link CacheError}.
 */
export type CacheErrorCode =
  | 'ADAPTER_UNAVAILABLE'
  | 'ADAPTER_TIMEOUT'
  | 'CIRCUIT_OPEN'
  | 'BULKHEAD_REJECTED'
  | 'ABORTED'
  | 'DEADLINE_EXCEEDED'
  | 'SERIALIZATION_FAILED'
  | 'SCHEMA_VALIDATION_FAILED'
  | 'INTEGRITY_VIOLATION'
  | 'HOOK_FAILED'
  | 'VALUE_TOO_LARGE'
  | 'POLICY_VIOLATION'
  | 'LOCK_TIMEOUT'
  | 'FETCH_FAILED'
  | 'CAS_CONFLICT'
  | 'ENGINE_NOT_READY'
  | 'UNSUPPORTED_CAPABILITY';

/**
 * Base error for everything the engine throws.
 * `key` is ALWAYS redacted (see {@link IKeyRedactor}); `cause` preserves the original.
 */
export interface CacheError extends Error {
  readonly code: CacheErrorCode;
  /** True if retrying the same operation may succeed (drives {@link IRetryPolicy}). */
  readonly retryable: boolean;
  /** True if this error should count against a circuit breaker. Aborts never do. */
  readonly countsAsFailure: boolean;
  readonly tier?: string;
  readonly adapterId?: string;
  readonly redactedKey?: string;
  readonly cause?: unknown;
}

// ════════════════════════════════════════════════════════════════════════════
// §3  OPERATION CONTEXT  (cancellation · deadlines · tracing · tenancy)
// ════════════════════════════════════════════════════════════════════════════

/** W3C trace-context compatible carrier. */
export interface TraceContext {
  readonly traceId: string;
  readonly spanId: string;
  readonly sampled: boolean;
  readonly baggage?: Readonly<Record<string, string>>;
}

/**
 * Per-call execution context. Created by the engine from user options and
 * threaded through EVERY internal collaborator (hooks, adapters, breakers, fetchers).
 *
 * Rules for implementers:
 * 1. Always honour `signal`; check `signal.aborted` before starting costly work.
 * 2. The effective signal is the *merge* of: caller signal + deadline timer + engine shutdown signal.
 * 3. Never mutate; derive child contexts via {@link IOperationContextFactory.derive}.
 */
export interface OperationContext {
  readonly operationId: string;
  readonly signal: AbortSignal;
  /** Absolute deadline. Nested calls inherit the *earlier* of parent/child deadlines. */
  readonly deadline?: EpochMs;
  readonly tenantId?: string;
  readonly trace?: TraceContext;
  /** Free-form, low-cardinality attributes that flow into telemetry. */
  readonly attributes?: Readonly<Record<string, string | number | boolean>>;
  /** Hint for internal queues (bulkheads, scheduler). */
  readonly priority?: 'critical' | 'normal' | 'background';
}

/** What callers may supply; the engine upgrades it to a full {@link OperationContext}. */
export interface CallerContext {
  signal?: AbortSignal;
  timeoutMs?: DurationMs;
  tenantId?: string;
  trace?: TraceContext;
  attributes?: Readonly<Record<string, string | number | boolean>>;
  priority?: OperationContext['priority'];
}

/** Builds and derives {@link OperationContext}s (merges signals, clamps deadlines). */
export interface IOperationContextFactory {
  create(caller: CallerContext | undefined): OperationContext;
  derive(parent: OperationContext, overrides?: Partial<Pick<OperationContext, 'signal' | 'deadline' | 'attributes'>>): OperationContext;
}

// ════════════════════════════════════════════════════════════════════════════
// §4  ENTRY ENVELOPE  (self-describing storage format)
// ════════════════════════════════════════════════════════════════════════════

/** Describes one hook application so reads can reverse it exactly, even after reconfiguration. */
export interface HookChainEntry {
  readonly hookId: string;
  readonly hookVersion: number;
  /** Hook-defined metadata (e.g. encryption key id, IV, compression level). MUST NOT contain secrets. */
  readonly params?: Readonly<Record<string, string | number>>;
}

/** Integrity seal over `(key ‖ header-without-seal ‖ payload)` — binds data to its key and metadata. */
export interface IntegritySeal {
  readonly algorithm: 'sha256' | 'hmac-sha256' | 'crc32c' | (string & {});
  readonly digest: Bytes;
  readonly keyId?: string;
}

/** Metadata persisted with every entry. Versioned so the format can evolve. */
export interface EntryHeader {
  /** Envelope format version (engine-owned). */
  readonly formatVersion: number;
  /** Namespace schema version (user-owned); mismatch triggers migration or a miss. */
  readonly schemaVersion: number;
  readonly serializerId: string;
  /** Hooks applied on write, in application order. Read applies them in reverse. */
  readonly hookChain: readonly HookChainEntry[];
  readonly createdAt: EpochMs;
  /** Hard expiry; after this the entry MUST NOT be served. */
  readonly expiresAt: EpochMs;
  /** Soft expiry; between `staleAt` and `expiresAt` the entry is *stale* (SWR / stale-if-error). */
  readonly staleAt?: EpochMs;
  readonly tags: readonly Tag[];
  /** Namespace generation at write time; lower than current ⇒ entry is logically deleted. */
  readonly generation: number;
  /** Per-tag epochs at write time (only when tag invalidation uses the `epoch` strategy). */
  readonly tagEpochs?: Readonly<Record<Tag, number>>;
  /** `negative` entries cache "known absent" results (stops cache-penetration). */
  readonly kind: 'value' | 'negative';
  /** Eviction weight (defaults to payload size). */
  readonly cost: number;
  readonly sensitivity: DataSensitivity;
  readonly integrity?: IntegritySeal;
}

/** The ONLY unit adapters store and return. */
export interface EncodedEntry {
  readonly header: EntryHeader;
  /** Serialized + hook-transformed bytes. Opaque to adapters. */
  readonly payload: Bytes;
  /** Present when the adapter supports CAS and the entry came from a read. */
  readonly casToken?: CasToken;
}

// ════════════════════════════════════════════════════════════════════════════
// §5  SERIALIZATION & TYPE SAFETY
// ════════════════════════════════════════════════════════════════════════════

/**
 * Converts values to/from bytes. Registered by `id`; the id is stored in the header
 * so multiple serializers can coexist (e.g. migrating JSON → MessagePack).
 *
 * Contract: `deserialize(serialize(v))` must be structurally equal to `v`.
 * Implementations must reject (throw) rather than silently lose data (e.g. `undefined`, `BigInt`, cycles).
 */
export interface ISerializer {
  readonly id: string;
  readonly contentType: string;
  serialize(value: unknown, ctx: OperationContext): Awaitable<Bytes>;
  deserialize(bytes: Bytes, ctx: OperationContext): Awaitable<unknown>;
}

/**
 * Runtime schema bridge (Zod/Valibot/io-ts/Ajv adapters implement this).
 * Gives compile-time AND runtime type safety: cached bytes are untrusted input.
 */
export interface ISchema<T> {
  /** Throws or returns failure; MUST NOT return partially valid objects. */
  validate(input: unknown): SchemaResult<T>;
  /** Optional upgrade from older persisted shapes. Return `undefined` to treat as a miss. */
  migrate?(input: unknown, fromVersion: number): SchemaResult<T> | undefined;
}

export type SchemaResult<T> =
  | { readonly ok: true; readonly value: T }
  | { readonly ok: false; readonly issues: readonly string[] };

/** Registry of serializers. The engine resolves by id on read and by namespace config on write. */
export interface ISerializerRegistry {
  register(serializer: ISerializer): void;
  get(id: string): ISerializer;
  readonly defaultId: string;
}

// ════════════════════════════════════════════════════════════════════════════
// §6  KEY STRATEGY  (tenant isolation, versioning, length safety)
// ════════════════════════════════════════════════════════════════════════════

/**
 * Turns `(tenant, namespace, logical key)` into the physical {@link CacheKey}.
 *
 * Requirements:
 * - **Injective** within a namespace (no collisions); hash long keys with a collision-resistant hash.
 * - **Tenant-isolating**: two tenants can never produce the same physical key.
 * - **Delimiter-safe**: logical keys containing separators must be encoded, not concatenated.
 * - **Bounded**: respects `adapter.capabilities.maxKeyBytes`.
 * - **Parseable prefix** so `scan`/prefix invalidation works: `{app}:{env}:{ns}:v{schema}:{tenant}:{key}`.
 */
export interface IKeyStrategy {
  build(parts: KeyParts): CacheKey;
  /** Prefix for namespace-wide operations (scan, clear, metrics scoping). */
  namespacePrefix(namespace: string, tenantId?: string): string;
}

export interface KeyParts {
  readonly namespace: string;
  readonly schemaVersion: number;
  readonly logicalKey: LogicalKey;
  readonly tenantId?: string;
}

/** Redacts keys for logs/metrics/traces/errors. Default must never emit raw keys. */
export interface IKeyRedactor {
  redact(key: CacheKey | LogicalKey): string;
}

// ════════════════════════════════════════════════════════════════════════════
// §7  ADAPTER  (the Strategy)
// ════════════════════════════════════════════════════════════════════════════

/** How an adapter reports what it can do; the engine plans around this. */
export interface AdapterCapabilities {
  readonly maxKeyBytes: number;
  readonly maxValueBytes: number;
  /** Adapter enforces TTL natively. If false the engine checks `header.expiresAt` on every read. */
  readonly nativeTtl: boolean;
  readonly batch: boolean;
  /** `compareAndSet` / versioned writes → implements {@link IAtomicAdapter}. */
  readonly atomic: boolean;
  /** Native tag index → implements {@link ITaggableAdapter}. */
  readonly tags: boolean;
  /** Key iteration → implements {@link IScannableAdapter}. */
  readonly scan: boolean;
  /** Cross-node notifications → implements {@link IPubSubAdapter}. */
  readonly pubSub: boolean;
  /** Distributed locks → implements {@link ILockAdapter}. */
  readonly locks: boolean;
  /** Bounded memory + eviction → implements {@link IEvictableAdapter}. */
  readonly evictable: boolean;
  /** Survives process restart. */
  readonly durable: boolean;
  /** Shared across processes/nodes (L2) vs private to this isolate (L1). */
  readonly scope: 'isolate' | 'host' | 'cluster';
}

/** Per-write adapter instructions (already resolved by the engine). */
export interface AdapterWriteOptions {
  /** Remaining time-to-live; adapters with `nativeTtl` MUST honour it. */
  readonly ttlMs: DurationMs;
  /** Conditional write semantics; unsupported conditions → `UNSUPPORTED_CAPABILITY`. */
  readonly condition?: WriteCondition;
}

export type WriteCondition =
  | { readonly kind: 'if-absent' }
  | { readonly kind: 'if-present' }
  | { readonly kind: 'if-cas'; readonly token: CasToken }
  /** Write only if stored generation < supplied one (prevents stale overwrite after races). */
  | { readonly kind: 'if-newer'; readonly generation: number };

export interface WriteOutcome {
  readonly stored: boolean;
  /** Why it wasn't stored (condition failed, rejected by admission policy, over capacity…). */
  readonly reason?: 'condition-failed' | 'rejected-by-admission' | 'too-large' | 'capacity';
  readonly casToken?: CasToken;
}

/** Per-key results for batch writes — partial failure is normal, not exceptional. */
export interface BatchWriteOutcome {
  readonly results: ReadonlyMap<CacheKey, WriteOutcome | CacheError>;
}

export type AdapterHealth =
  | { readonly status: 'healthy'; readonly latencyMs: DurationMs }
  | { readonly status: 'degraded'; readonly reason: string; readonly latencyMs?: DurationMs }
  | { readonly status: 'unavailable'; readonly reason: string };

/**
 * **Adapter contract (Strategy).** Implement this to plug in a backend.
 *
 * ### Mandatory rules
 * 1. **Never interpret `payload`** and never throw away `header`; store both verbatim.
 * 2. **Never throw for a miss** — return `undefined` / omit from the map.
 * 3. **Honour `ctx.signal`** on every I/O call; reject with a `CacheError{code:'ABORTED'}`.
 * 4. **Idempotent lifecycle**: `start()` and `stop()` may be called repeatedly.
 * 5. **No internal retries/breakers** — resilience is the engine's job (avoids retry storms multiplying).
 * 6. **Must be safe for concurrent calls** from many async contexts. Document any additional
 *    guarantees (e.g. linearizable per key) in `capabilities`/class docs.
 * 7. **Return fresh copies** of byte buffers if you retain internal references (data safety).
 */
export interface ICacheAdapter {
  /** Unique, stable id (used in metrics labels and breaker names). */
  readonly id: string;
  /** Backend kind, e.g. `'memory' | 'redis' | 'memcached' | 'tiered'`. */
  readonly kind: string;
  readonly capabilities: AdapterCapabilities;

  start(ctx: OperationContext): Promise<void>;
  /** Flush pending work and release resources. Must be bounded by `ctx.deadline`. */
  stop(ctx: OperationContext): Promise<void>;
  health(ctx: OperationContext): Promise<AdapterHealth>;

  get(key: CacheKey, ctx: OperationContext): Promise<EncodedEntry | undefined>;
  /** Missing keys are simply absent from the returned map. */
  getMany(keys: readonly CacheKey[], ctx: OperationContext): Promise<ReadonlyMap<CacheKey, EncodedEntry>>;
  set(key: CacheKey, entry: EncodedEntry, options: AdapterWriteOptions, ctx: OperationContext): Promise<WriteOutcome>;
  setMany(entries: ReadonlyMap<CacheKey, EncodedEntry>, options: AdapterWriteOptions, ctx: OperationContext): Promise<BatchWriteOutcome>;
  /** @returns `true` if something was deleted. */
  delete(key: CacheKey, ctx: OperationContext): Promise<boolean>;
  /** @returns number of entries actually removed. */
  deleteMany(keys: readonly CacheKey[], ctx: OperationContext): Promise<number>;
  /** Cheap existence check; MUST NOT transfer the payload when the backend can avoid it. */
  has(key: CacheKey, ctx: OperationContext): Promise<boolean>;
  /** Extend/replace remaining TTL without rewriting the payload. */
  touch(key: CacheKey, ttlMs: DurationMs, ctx: OperationContext): Promise<boolean>;
}

/** Optional capability: atomic read-modify-write primitives. Check `capabilities.atomic`. */
export interface IAtomicAdapter extends ICacheAdapter {
  /** Conditional write; returns `stored:false` + `condition-failed` on token mismatch. */
  compareAndSet(key: CacheKey, entry: EncodedEntry, expected: CasToken | null, options: AdapterWriteOptions, ctx: OperationContext): Promise<WriteOutcome>;
  /** Atomic counter (bypasses envelope; for rate limiters / epochs). */
  increment(key: CacheKey, delta: number, ttlMs: DurationMs | undefined, ctx: OperationContext): Promise<number>;
}

/** Optional capability: server-side tag index. Without it the engine uses {@link IEpochStore}. */
export interface ITaggableAdapter extends ICacheAdapter {
  deleteByTag(tag: Tag, namespacePrefix: string, ctx: OperationContext): Promise<number>;
}

/** Optional capability: key iteration (admin, prefix invalidation). Must be cursor/stream based. */
export interface IScannableAdapter extends ICacheAdapter {
  scan(prefix: string, options: { readonly batchSize?: number }, ctx: OperationContext): AsyncIterable<CacheKey>;
  deleteByPrefix(prefix: string, ctx: OperationContext): Promise<number>;
}

/** Optional capability: broadcast channel used by the {@link IInvalidationBus}. */
export interface IPubSubAdapter extends ICacheAdapter {
  publish(channel: string, message: Bytes, ctx: OperationContext): Promise<void>;
  subscribe(channel: string, handler: (message: Bytes) => void): Promise<Unsubscribe>;
}

/** Optional capability: lease-based distributed lock (see §9). */
export interface ILockAdapter extends ICacheAdapter {
  acquireLock(resource: string, options: LockOptions, ctx: OperationContext): Promise<IFencedLease | undefined>;
}

/** Optional capability: bounded stores that evict (see §11). */
export interface IEvictableAdapter extends ICacheAdapter {
  readonly evictionPolicy: IEvictionPolicy;
  readonly admissionPolicy?: IAdmissionPolicy;
  readonly budget: MemoryBudget;
  usage(): MemoryUsage;
  /** Force-evict at least `bytes`; returns bytes freed. */
  shrink(bytes: number): number;
}

/** Type guards — the engine MUST feature-detect via these, never via `instanceof`. */
export interface IAdapterCapabilityGuards {
  isAtomic(a: ICacheAdapter): a is IAtomicAdapter;
  isTaggable(a: ICacheAdapter): a is ITaggableAdapter;
  isScannable(a: ICacheAdapter): a is IScannableAdapter;
  isPubSub(a: ICacheAdapter): a is IPubSubAdapter;
  isLockCapable(a: ICacheAdapter): a is ILockAdapter;
  isEvictable(a: ICacheAdapter): a is IEvictableAdapter;
}

// ════════════════════════════════════════════════════════════════════════════
// §8  HOOKS  (encryption-at-rest, compression, integrity, …)
// ════════════════════════════════════════════════════════════════════════════

/** Execution info handed to hooks. */
export interface HookContext {
  readonly op: OperationContext;
  /**
   * Physical key. Security hooks MUST bind it into their output (e.g. AES-GCM
   * Additional Authenticated Data) so ciphertext can't be swapped between keys.
   */
  readonly key: CacheKey;
  readonly namespace: string;
  readonly sensitivity: DataSensitivity;
  /** Header fields known at this stage (timestamps, tags, schemaVersion…). */
  readonly header: Readonly<Partial<EntryHeader>>;
  /** On read only: the params this hook recorded when it wrote the entry. */
  readonly recordedParams?: HookChainEntry['params'];
}

export interface HookWriteResult {
  readonly payload: Bytes;
  /** Persisted in `header.hookChain` so reads can reverse this exact transformation. */
  readonly params?: HookChainEntry['params'];
}

/**
 * **Byte-level transform applied between serialization and the adapter.**
 *
 * Ordering: write runs by ascending `order`, read by descending (strict mirror).
 * Conventional order bands:
 * ```text
 *   100  compression      (compress BEFORE encrypt; ciphertext is incompressible)
 *   200  encryption
 *   300  integrity / HMAC (outermost, so tampering is caught before decrypt)
 * ```
 *
 * Contract:
 * - **Pure w.r.t. input**: never mutate the input buffer.
 * - **Version everything**: bump `version` on any incompatible change; keep old versions
 *   decodable via {@link IHookRegistry} so rolling deployments and key rotation work.
 * - **Failure policy**: security hooks (encryption/integrity) MUST be `fail-closed`.
 *   Optimisation hooks (compression) may be `bypass` (store untransformed, record nothing).
 * - **CPU-heavy hooks** should declare `cost: 'cpu-heavy'` so the engine may offload large payloads
 *   to {@link ICpuOffloader}.
 */
export interface ICacheHook {
  readonly id: string;
  readonly version: number;
  readonly order: number;
  readonly failurePolicy: 'fail-closed' | 'bypass';
  readonly cost?: 'light' | 'cpu-heavy';
  /** Return `false` to skip (e.g. compression below 1 KiB; encryption for `public` data). */
  appliesTo?(ctx: HookContext, payload: Bytes): boolean;
  onWrite(payload: Bytes, ctx: HookContext): Awaitable<HookWriteResult>;
  onRead(payload: Bytes, ctx: HookContext): Awaitable<Bytes>;
}

/** Resolves `(id, version)` → hook. Keeps retired versions available for decoding. */
export interface IHookRegistry {
  register(hook: ICacheHook): void;
  /** @throws CacheError `HOOK_FAILED` if the exact version isn't registered. */
  resolve(id: string, version: number): ICacheHook;
  /** Active chain for writes, sorted ascending by `order`. */
  activeChain(namespace: string): readonly ICacheHook[];
}

// ════════════════════════════════════════════════════════════════════════════
// §9  SYNCHRONIZATION  (in-process → cross-process → cluster)
// ════════════════════════════════════════════════════════════════════════════

export type CoalescingScope = 'none' | 'process' | 'cluster';

/**
 * **Single-flight / request coalescing.** N concurrent callers for the same key share
 * ONE origin call (kills thundering herds).
 *
 * Abort semantics (critical):
 * - Each waiter has its own `signal`; aborting one waiter rejects *only that waiter*.
 * - The shared execution is aborted only when **all** waiters have aborted (ref-counted).
 * - The execution's own signal also fires on deadline/shutdown.
 */
export interface ISingleFlight {
  run<T>(key: CacheKey, task: (sharedSignal: AbortSignal) => Promise<T>, waiter: OperationContext): Promise<SingleFlightResult<T>>;
  /** Number of keys currently in flight (telemetry gauge). */
  readonly inFlight: number;
}

export interface SingleFlightResult<T> {
  readonly value: T;
  /** `true` if this caller started the work; `false` if it piggy-backed. */
  readonly leader: boolean;
}

/** Process-local keyed mutual exclusion (async-safe, FIFO, abortable). */
export interface IKeyedMutex {
  acquire(key: CacheKey, options: { readonly timeoutMs?: DurationMs }, ctx: OperationContext): Promise<IReleasable>;
}

export interface IReleasable {
  release(): void;
}

export interface LockOptions {
  /** Lease length; lock auto-expires so crashed holders can't deadlock the cluster. */
  readonly ttlMs: DurationMs;
  /** Max time to wait for acquisition. `0` = try-lock. */
  readonly waitMs: DurationMs;
  /** Auto-renew while the holder is alive (heartbeat at ttl/3). */
  readonly autoRenew?: boolean;
}

/**
 * Lease with a **fencing token** — a monotonically increasing number the protected
 * resource uses to reject writes from a holder whose lease silently expired
 * (GC pause, network partition). Pair with `WriteCondition{kind:'if-newer'}`.
 */
export interface IFencedLease extends IReleasable {
  readonly resource: string;
  readonly fencingToken: bigint;
  readonly expiresAt: EpochMs;
  /** Fires if the lease is lost (expiry/renewal failure). Holders must stop work. */
  readonly lost: AbortSignal;
  renew(ttlMs: DurationMs): Promise<boolean>;
}

export interface IDistributedLockProvider {
  /** `undefined` = not acquired within `waitMs` (NOT an error). */
  acquire(resource: string, options: LockOptions, ctx: OperationContext): Promise<IFencedLease | undefined>;
}

/** Bundle injected into the engine. `distributedLock` is optional; absence downgrades `'cluster'` scope to `'process'`. */
export interface ISynchronizationProvider {
  readonly singleFlight: ISingleFlight;
  readonly mutex: IKeyedMutex;
  readonly distributedLock?: IDistributedLockProvider;
}

// ════════════════════════════════════════════════════════════════════════════
// §10  RESILIENCE  (circuit breakers · retry · timeout · bulkhead · fallback)
// ════════════════════════════════════════════════════════════════════════════

export type CircuitState = 'closed' | 'open' | 'half-open';

export interface CircuitBreakerConfig {
  /** Sliding window used for rate calculations. */
  readonly window: { readonly type: 'count' | 'time'; readonly size: number };
  /** Don't evaluate until this many calls are in the window (avoids tripping on 1/1 failures). */
  readonly minimumThroughput: number;
  /** Trip when failures/total ≥ this (0‒1). */
  readonly failureRateThreshold: number;
  /** Trip when slow calls/total ≥ this (0‒1). */
  readonly slowCallRateThreshold?: number;
  readonly slowCallDurationMs?: DurationMs;
  /** Time to stay open before probing. */
  readonly openDurationMs: DurationMs;
  /** ±jitter ratio on `openDurationMs` so a fleet doesn't probe in lock-step. */
  readonly openJitterRatio?: number;
  /** Concurrent probe calls allowed while half-open; all must succeed to close. */
  readonly halfOpenMaxProbes: number;
  /**
   * Classifier. Default: `err.countsAsFailure`. **Aborts, caller cancellations and
   * validation errors must return `false`.**
   */
  readonly isFailure?: (error: unknown) => boolean;
}

export interface CircuitSnapshot {
  readonly name: string;
  readonly state: CircuitState;
  readonly failureRate: number;
  readonly slowCallRate: number;
  readonly callsInWindow: number;
  readonly openedAt?: EpochMs;
  readonly nextProbeAt?: EpochMs;
}

/**
 * Circuit breaker. The wrapped function receives an `AbortSignal` that fires when:
 * the caller aborts, the deadline passes, OR the breaker force-opens mid-flight.
 * When open, `execute` rejects immediately with `CIRCUIT_OPEN` (fail-fast, no I/O).
 */
export interface ICircuitBreaker {
  readonly name: string;
  readonly state: CircuitState;
  execute<T>(fn: (signal: AbortSignal) => Promise<T>, ctx: OperationContext): Promise<T>;
  snapshot(): CircuitSnapshot;
  /** Operator controls (admin endpoints / chaos tests). */
  forceOpen(reason: string): void;
  reset(): void;
  onStateChange(listener: (from: CircuitState, to: CircuitState, snap: CircuitSnapshot) => void): Unsubscribe;
}

/**
 * One breaker per *protected dependency*, not per call site:
 * - `adapter:<id>` / `tier:<name>` protect the cache backends,
 * - `origin:<name>` protects the fetcher's upstream (DB, API), so a sick origin
 *   can never trip the cache breakers, and vice-versa.
 */
export interface IBreakerRegistry {
  get(name: string, config?: Partial<CircuitBreakerConfig>): ICircuitBreaker;
  all(): readonly CircuitSnapshot[];
}

export interface IRetryPolicy {
  readonly maxAttempts: number;
  /** Full-jitter exponential backoff recommended. */
  delayMs(attempt: number, error: unknown): DurationMs;
  isRetryable(error: unknown): boolean;
  /** Global retry budget (e.g. ≤10% of calls) prevents retry storms. */
  readonly budgetRatio?: number;
}

export interface BulkheadConfig {
  readonly maxConcurrent: number;
  readonly maxQueue: number;
  readonly queueTimeoutMs?: DurationMs;
}

/** Composed per-target protection. Execution order: Bulkhead → Breaker → Retry → Timeout → fn. */
export interface ResilienceProfile {
  readonly timeoutMs?: DurationMs;
  readonly retry?: IRetryPolicy;
  readonly breaker?: Partial<CircuitBreakerConfig>;
  readonly bulkhead?: BulkheadConfig;
  /** Fire a speculative second request after this delay (tail-latency hedging; reads only). */
  readonly hedgeAfterMs?: DurationMs;
}

export interface IResilienceExecutor {
  execute<T>(target: string, profile: ResilienceProfile, fn: (signal: AbortSignal) => Promise<T>, ctx: OperationContext): Promise<T>;
}

/**
 * What to serve when the primary path fails. Evaluated in listed order.
 * Fallback usage is ALWAYS reported via telemetry (`fallback-used` event).
 */
export type FallbackStrategy<T> =
  /** Serve an entry past `staleAt` (but before `staleMaxAgeMs` beyond it) if the origin/adapter fails. */
  | { readonly kind: 'stale-if-error'; readonly staleMaxAgeMs?: DurationMs }
  | { readonly kind: 'default'; readonly value: T | (() => T) }
  /** Skip the cache layer entirely and call the origin (adapter failure only). */
  | { readonly kind: 'bypass-cache' }
  | { readonly kind: 'custom'; readonly handler: (error: CacheError, ctx: OperationContext) => Awaitable<T | undefined> }
  | { readonly kind: 'throw' };

// ════════════════════════════════════════════════════════════════════════════
// §11  EVICTION & INVALIDATION  (local policies + distributed coordination)
// ════════════════════════════════════════════════════════════════════════════

export interface MemoryBudget {
  readonly maxBytes?: number;
  readonly maxEntries?: number;
  /** Begin proactive eviction at this fraction of the budget (e.g. 0.9). */
  readonly softLimitRatio?: number;
}

export interface MemoryUsage {
  readonly bytes: number;
  readonly entries: number;
  readonly evictions: number;
}

export interface EntryAccessMeta {
  readonly cost: number;
  readonly createdAt: EpochMs;
  readonly expiresAt: EpochMs;
}

/**
 * **Local eviction policy** (LRU, LFU, SLRU, W-TinyLFU, GDSF, FIFO, TTL-heap…).
 * Owned by evictable adapters; swapping policies must not change adapter code.
 * Implementations must be O(1) amortised on the hot path (`onAccess`/`onInsert`).
 */
export interface IEvictionPolicy {
  readonly name: string;
  onInsert(key: CacheKey, meta: EntryAccessMeta): void;
  onAccess(key: CacheKey): void;
  onRemove(key: CacheKey): void;
  /** Return keys to evict, in order, to free ≥ `bytesNeeded`. Must not return the same key twice. */
  selectVictims(request: { readonly bytesNeeded: number; readonly maxVictims: number }): Iterable<CacheKey>;
}

/** Gatekeeper against cache pollution (TinyLFU doorkeeper): should `candidate` displace `victim`? */
export interface IAdmissionPolicy {
  shouldAdmit(candidate: CacheKey, victim: CacheKey): boolean;
}

/** Scope of an invalidation. */
export type InvalidationTarget =
  | { readonly kind: 'key'; readonly keys: readonly CacheKey[] }
  | { readonly kind: 'tag'; readonly namespace: string; readonly tag: Tag }
  | { readonly kind: 'namespace'; readonly namespace: string; readonly tenantId?: string }
  | { readonly kind: 'prefix'; readonly prefix: string };

/** Wire message broadcast between nodes. Must be idempotent and safely re-deliverable. */
export interface InvalidationMessage {
  readonly id: string;
  readonly originNodeId: string;
  readonly issuedAt: EpochMs;
  readonly target: InvalidationTarget;
  /** New epoch value when the invalidation was epoch-based. */
  readonly epoch?: number;
}

/**
 * Cluster-wide broadcast channel for invalidations (Redis Pub/Sub, NATS, Kafka, SNS…).
 * Delivery is **at-most-once and lossy by nature** — that's why {@link IDistributedEvictionCoordinator}
 * adds epoch reconciliation as a safety net.
 */
export interface IInvalidationBus {
  start(ctx: OperationContext): Promise<void>;
  stop(ctx: OperationContext): Promise<void>;
  publish(message: InvalidationMessage, ctx: OperationContext): Promise<void>;
  subscribe(handler: (message: InvalidationMessage) => Awaitable<void>): Unsubscribe;
}

/**
 * Durable counters used for **lazy invalidation** without scanning:
 * bumping `ns:<namespace>` instantly orphans every entry with a lower `header.generation`;
 * bumping `tag:<ns>:<tag>` does the same for tagged entries via `header.tagEpochs`.
 * Backed by an atomic adapter (INCR) or a database sequence.
 */
export interface IEpochStore {
  current(scope: string, ctx: OperationContext): Promise<number>;
  bump(scope: string, ctx: OperationContext): Promise<number>;
  /** Locally cached epochs, refreshed at most every `maxStalenessMs`. */
  currentCached(scope: string): number | undefined;
}

/** How tightly L1 nodes must track the source of truth. */
export type ConsistencyModel =
  | { readonly kind: 'ttl-only' }
  | { readonly kind: 'eventual'; readonly viaBus: true }
  | { readonly kind: 'bounded-staleness'; readonly maxStalenessMs: DurationMs }
  | { readonly kind: 'strong' };

/**
 * **Distributed eviction policy coordinator.**
 *
 * Layers of defence (use all in production):
 * 1. **Broadcast** — writer publishes an {@link InvalidationMessage}; peers drop L1 copies (fast, lossy).
 * 2. **Epochs** — entries carry generation/tag epochs; peers compare against cached epochs
 *    (correct even if a broadcast was lost).
 * 3. **Reconciliation** — on bus reconnect and every `reconcileIntervalMs`, refresh epochs and
 *    purge L1 entries that fall behind (anti-entropy).
 * 4. **TTL cap** — L1 TTL ≤ L2 TTL × factor, bounding worst-case staleness regardless of failures.
 *
 * Self-echo: messages whose `originNodeId === this node` must be ignored for local eviction.
 */
export interface IDistributedEvictionCoordinator {
  readonly consistency: ConsistencyModel;
  start(ctx: OperationContext): Promise<void>;
  stop(ctx: OperationContext): Promise<void>;
  /** Called by the engine after any local mutation/invalidation that peers must learn about. */
  announce(target: InvalidationTarget, ctx: OperationContext): Promise<void>;
  /** Is an entry read from a *local-scope* tier still valid per epochs? */
  isEntryCurrent(key: CacheKey, header: EntryHeader): boolean;
  /** Force an anti-entropy pass (also invoked automatically). */
  reconcile(ctx: OperationContext): Promise<ReconcileReport>;
}

export interface ReconcileReport {
  readonly epochsRefreshed: number;
  readonly entriesPurged: number;
  readonly durationMs: DurationMs;
}

// ════════════════════════════════════════════════════════════════════════════
// §12  MULTI-TIER / HYBRID  (the Composite adapter)
// ════════════════════════════════════════════════════════════════════════════

export type TierReadStrategy =
  /** Probe L1, then L2, … (lowest latency, default). */
  | 'sequential'
  /** Probe all tiers concurrently, first valid hit wins (lowest tail latency, higher load). */
  | 'race';

export type TierWriteStrategy =
  /** Write all tiers before acknowledging. Strongest consistency, slowest. */
  | 'write-through'
  /** Write fastest tier now; propagate to slower tiers asynchronously, with a bounded queue. */
  | 'write-behind'
  /** Write only the slowest (authoritative) tier; faster tiers fill on read. */
  | 'write-around';

export type PromotionPolicy =
  | { readonly kind: 'never' }
  | { readonly kind: 'always' }
  /** Promote after N hits within `windowMs` (keeps one-hit-wonders out of L1). */
  | { readonly kind: 'on-nth-hit'; readonly hits: number; readonly windowMs: DurationMs };

/** Declarative description of a single tier. */
export interface TierSpec {
  /** `'l1-memory'`, `'l2-redis'`, … Stable; used in metrics. */
  readonly name: string;
  readonly adapter: ICacheAdapter;
  /** Tiers are ordered fastest → slowest in the array; this is for documentation/telemetry. */
  readonly role: 'hot' | 'warm' | 'cold';
  /** This tier's TTL = min(entry TTL × `ttlFactor`, `maxTtlMs`). Usually L1 ≪ L2. */
  readonly ttl?: { readonly factor?: number; readonly maxTtlMs?: DurationMs };
  /** Skip storing entries larger than this (large objects shouldn't evict thousands of small L1 entries). */
  readonly maxEntryBytes?: number;
  readonly readEnabled?: boolean;
  readonly writeEnabled?: boolean;
  /** Overrides engine defaults for this tier's breaker/timeout/retry. */
  readonly resilience?: ResilienceProfile;
  /** Whether a failure of this tier must fail the whole operation. Default `false` (best-effort). */
  readonly required?: boolean;
}

export interface TieringPolicy {
  readonly read: TierReadStrategy;
  readonly write: TierWriteStrategy;
  readonly promotion: PromotionPolicy;
  /**
   * `inclusive`: higher tiers also hold lower tiers' data (classic).
   * `exclusive`: an entry lives in exactly one tier; promotion = move, eviction = demote.
   */
  readonly inclusion: 'inclusive' | 'exclusive';
  /** Demote L1 evictees into L2 (exclusive mode / victim-cache behaviour). */
  readonly demoteOnEvict?: boolean;
  /** Write-behind queue bounds. */
  readonly writeBehind?: { readonly maxQueueDepth: number; readonly overflow: 'drop-oldest' | 'reject' | 'block' };
}

/** Which tier served a read and how. */
export interface TierProvenance {
  readonly tier: string;
  readonly adapterId: string;
  readonly promotedTo?: readonly string[];
  /** Tiers that were skipped (open breaker, disabled, errored) before this hit. */
  readonly skipped?: readonly { readonly tier: string; readonly reason: 'circuit-open' | 'disabled' | 'error' | 'timeout' }[];
}

export interface TieredReadResult {
  readonly entry: EncodedEntry;
  readonly provenance: TierProvenance;
}

export interface TierStatus {
  readonly name: string;
  readonly health: AdapterHealth;
  readonly circuit: CircuitSnapshot;
  readonly readEnabled: boolean;
  readonly writeEnabled: boolean;
  readonly usage?: MemoryUsage;
}

/**
 * **Hierarchical strategy interface.** It IS an {@link ICacheAdapter} (Composite pattern):
 * the engine treats `L1▸L2▸L3` exactly like a single backend, yet can ask for provenance.
 *
 * Responsibilities: tier traversal, promotion/demotion, write strategies, per-tier
 * breakers, partial-failure tolerance (skip a tier whose circuit is open), runtime tier
 * toggling for incident response. It does NOT handle serialization, hooks or fallbacks.
 */
export interface ITierOrchestrator extends ICacheAdapter {
  readonly tiers: readonly TierSpec[];
  readonly policy: TieringPolicy;
  /** Same as `get` but reports which tier answered (feeds telemetry + `CacheLookup.source`). */
  getWithProvenance(key: CacheKey, ctx: OperationContext): Promise<TieredReadResult | undefined>;
  status(ctx: OperationContext): Promise<readonly TierStatus[]>;
  /** Incident response: take a tier out of rotation without redeploying. */
  setTierEnabled(tier: string, enabled: { readonly read?: boolean; readonly write?: boolean }): void;
  /** Wait until write-behind queues are empty (graceful shutdown, tests). */
  flushPending(ctx: OperationContext): Promise<void>;
}

// ════════════════════════════════════════════════════════════════════════════
// §13  OBSERVABILITY  (metrics · traces · events · stats)
// ════════════════════════════════════════════════════════════════════════════

/** Low-cardinality labels only! Never put keys, tenant ids or user ids in metric attributes. */
export type MetricAttributes = Readonly<Record<string, string | number | boolean>>;

/** Vendor-neutral metrics facade (OpenTelemetry, Prometheus, StatsD adapters implement it). */
export interface IMetricsRecorder {
  counter(name: CacheMetricName, value: number, attributes?: MetricAttributes): void;
  histogram(name: CacheMetricName, value: number, attributes?: MetricAttributes): void;
  /** Observable gauge; callback is polled by the exporter. */
  gauge(name: CacheMetricName, observe: () => number, attributes?: MetricAttributes): void;
}

/**
 * Canonical metric catalogue. Standard attributes: `namespace`, `tier`, `adapter`, `op`,
 * `result` (`hit|stale|miss|negative|error`), `origin`, `reason`.
 *
 * Derive dashboards from these (hit ratio = hits / requests, etc.).
 */
export type CacheMetricName =
  | 'cache.requests'            // counter   op, result, tier, namespace
  | 'cache.operation.duration'  // histogram op, tier, namespace (ms)
  | 'cache.fetch.duration'      // histogram origin, result (ms)
  | 'cache.fetch.coalesced'     // counter   followers served by a leader
  | 'cache.fetch.aborted'       // counter   reason: caller|deadline|shutdown|breaker
  | 'cache.fallback.used'       // counter   strategy
  | 'cache.evictions'           // counter   tier, reason: capacity|expired|invalidated|admission
  | 'cache.invalidations'       // counter   target kind, direction: sent|received
  | 'cache.entry.bytes'         // histogram namespace (post-hook payload size)
  | 'cache.compression.ratio'   // histogram
  | 'cache.breaker.state'       // gauge     breaker (0 closed, 1 half-open, 2 open)
  | 'cache.breaker.rejected'    // counter   breaker
  | 'cache.bulkhead.queue'      // gauge     target
  | 'cache.integrity.failures'  // counter   namespace, reason
  | 'cache.memory.bytes'        // gauge     tier
  | 'cache.writebehind.depth'   // gauge     tier
  | 'cache.singleflight.inflight'; // gauge

export interface ISpan {
  setAttributes(attributes: MetricAttributes): void;
  recordError(error: unknown): void;
  end(): void;
}

/** Tracing facade. One span per public operation; child spans per tier/hook/fetch. */
export interface ITracer {
  startSpan(name: string, parent: TraceContext | undefined, attributes?: MetricAttributes): ISpan;
}

/** Structured domain events — drive logs, audit trails, alerting and in-process subscribers. */
export type CacheEvent =
  | { readonly type: 'hit' | 'miss' | 'stale-served' | 'negative-hit'; readonly namespace: string; readonly tier?: string; readonly redactedKey: string }
  | { readonly type: 'set' | 'delete'; readonly namespace: string; readonly redactedKey: string; readonly bytes?: number }
  | { readonly type: 'evict'; readonly tier: string; readonly reason: 'capacity' | 'expired' | 'invalidated' | 'admission'; readonly count: number }
  | { readonly type: 'fetch-start' | 'fetch-success'; readonly origin: string; readonly redactedKey: string; readonly leader: boolean }
  | { readonly type: 'fetch-failed'; readonly origin: string; readonly error: CacheError }
  | { readonly type: 'fetch-aborted'; readonly origin: string; readonly reason: 'caller' | 'deadline' | 'shutdown' | 'breaker' }
  | { readonly type: 'coalesced'; readonly redactedKey: string; readonly waiters: number }
  | { readonly type: 'fallback-used'; readonly strategy: FallbackStrategy<unknown>['kind']; readonly cause: CacheError }
  | { readonly type: 'breaker-transition'; readonly breaker: string; readonly from: CircuitState; readonly to: CircuitState }
  | { readonly type: 'tier-promoted'; readonly redactedKey: string; readonly from: string; readonly to: string }
  | { readonly type: 'tier-degraded'; readonly tier: string; readonly reason: string }
  | { readonly type: 'invalidation'; readonly direction: 'sent' | 'received'; readonly target: InvalidationTarget['kind'] }
  | { readonly type: 'integrity-violation' | 'poison-quarantined'; readonly namespace: string; readonly redactedKey: string; readonly reason: string }
  | { readonly type: 'hook-error'; readonly hookId: string; readonly error: CacheError }
  | { readonly type: 'adapter-error'; readonly adapterId: string; readonly error: CacheError }
  | { readonly type: 'engine-state'; readonly from: EngineState; readonly to: EngineState };

/** Delivery guarantees: listeners are invoked asynchronously, isolated (a throwing listener never affects the cache), and bounded. */
export interface ICacheEventBus {
  emit(event: CacheEvent): void;
  on(listener: (event: CacheEvent) => void, filter?: { readonly types?: readonly CacheEvent['type'][] }): Unsubscribe;
}

/** In-process rolling aggregates — powers health endpoints and tests without an external backend. */
export interface CacheStatsSnapshot {
  readonly window: { readonly from: EpochMs; readonly to: EpochMs };
  readonly total: StatBucket;
  readonly byNamespace: Readonly<Record<string, StatBucket>>;
  readonly byTier: Readonly<Record<string, StatBucket>>;
  readonly circuits: readonly CircuitSnapshot[];
  readonly singleFlightInFlight: number;
}

export interface StatBucket {
  readonly hits: number;
  readonly staleHits: number;
  readonly misses: number;
  readonly negativeHits: number;
  readonly errors: number;
  readonly sets: number;
  readonly deletes: number;
  readonly evictions: number;
  readonly fetches: number;
  readonly coalesced: number;
  readonly fallbacks: number;
  readonly hitRatio: number;
  readonly latencyMs: { readonly p50: number; readonly p95: number; readonly p99: number };
}

export interface ICacheStatsAggregator {
  snapshot(): CacheStatsSnapshot;
  reset(): void;
}

/** Everything telemetry-related, injected as one unit. Implementations MUST be non-blocking and never throw. */
export interface ICacheTelemetry {
  readonly metrics: IMetricsRecorder;
  readonly tracer: ITracer;
  readonly events: ICacheEventBus;
  readonly stats: ICacheStatsAggregator;
  readonly redactor: IKeyRedactor;
}

// ════════════════════════════════════════════════════════════════════════════
// §14  RUNTIME / EXECUTION MODELS
// ════════════════════════════════════════════════════════════════════════════

/** Time source. Injectable for deterministic tests and skew correction. */
export interface IClock {
  now(): EpochMs;
  /** Monotonic ms for measuring durations (immune to wall-clock jumps). */
  monotonic(): number;
}

export interface IRandom {
  /** [0,1). Used for TTL jitter, probabilistic early refresh, backoff jitter. */
  next(): number;
}

export interface BackgroundTask {
  readonly name: string;
  /** Tasks sharing a `dedupeKey` collapse into one (e.g. 100 SWR triggers for one key). */
  readonly dedupeKey?: string;
  readonly priority?: 'normal' | 'background';
  run(signal: AbortSignal): Promise<void>;
}

/**
 * Runs fire-and-forget work (SWR refresh, write-behind, reconciliation) under bounded
 * concurrency with backpressure. Errors are routed to telemetry, never unhandled rejections.
 */
export interface IBackgroundScheduler {
  schedule(task: BackgroundTask, options?: { readonly delayMs?: DurationMs }): 'queued' | 'deduplicated' | 'rejected';
  readonly pending: number;
  /** Await completion of queued work or abort at `ctx.deadline`. */
  drain(ctx: OperationContext): Promise<void>;
}

export type OffloadableOp = 'serialize' | 'deserialize' | 'compress' | 'decompress' | 'encrypt' | 'decrypt' | 'hash';

/**
 * Moves CPU-bound work off the event loop (worker_threads pool). Payloads below
 * `thresholdBytes` stay inline (transfer cost > compute cost). Buffers are transferred, not copied.
 */
export interface ICpuOffloader {
  readonly thresholdBytes: number;
  run(op: OffloadableOp, handlerId: string, payload: Bytes, ctx: OperationContext): Promise<Bytes>;
}

/** Tunables for how the engine executes work. */
export interface ExecutionPolicy {
  /** `'inline'` = everything on the calling event-loop turn; `'offload-large'` = use {@link ICpuOffloader} above threshold. */
  readonly model: 'inline' | 'offload-large';
  readonly backgroundConcurrency: number;
  /** Max concurrent *distinct* keys in `getMany`/`setMany` fan-out per adapter call. */
  readonly batchChunkSize: number;
}

/** Runtime services bundle. */
export interface IRuntimeServices {
  readonly nodeId: string;
  readonly clock: IClock;
  readonly random: IRandom;
  readonly scheduler: IBackgroundScheduler;
  readonly cpuOffloader?: ICpuOffloader;
  readonly contexts: IOperationContextFactory;
}

// ════════════════════════════════════════════════════════════════════════════
// §15  PUBLIC API  (the consumer-facing gateway)
// ════════════════════════════════════════════════════════════════════════════

/** Engine lifecycle. `degraded` = serving, but ≥1 required dependency is impaired. */
export type EngineState = 'created' | 'starting' | 'ready' | 'degraded' | 'draining' | 'stopped';

/** Result of a lookup, with provenance. Discriminated by `status` for exhaustive handling. */
export type CacheLookup<T> =
  | { readonly status: 'hit'; readonly value: T; readonly meta: EntryMeta; readonly source: LookupSource }
  /** Past soft expiry but within the stale window. Safe to use; a refresh may be running. */
  | { readonly status: 'stale'; readonly value: T; readonly meta: EntryMeta; readonly source: LookupSource; readonly refreshing: boolean }
  /** Cached "does not exist" — do not hit the origin. */
  | { readonly status: 'negative'; readonly meta: EntryMeta; readonly source: LookupSource }
  | { readonly status: 'miss'; readonly degraded?: boolean };

export interface EntryMeta {
  readonly createdAt: EpochMs;
  readonly expiresAt: EpochMs;
  readonly staleAt?: EpochMs;
  readonly tags: readonly Tag[];
  readonly ageMs: DurationMs;
  readonly casToken?: CasToken;
}

export interface LookupSource {
  readonly tier?: string;
  readonly adapterId?: string;
  /** `true` if served via fallback (stale-if-error) rather than the normal path. */
  readonly viaFallback?: boolean;
}

/** Options common to reads. */
export interface ReadOptions extends CallerContext {
  /** `'bypass-local'` skips isolate-scope tiers (read-your-writes after cross-node writes). Default `'default'`. */
  readonly consistency?: 'default' | 'bypass-local';
  /** Accept entries between `staleAt` and `expiresAt`. Default `true` for getOrFetch, `false` for get. */
  readonly allowStale?: boolean;
  readonly failureMode?: FailureMode;
}

/** Options common to writes. */
export interface WriteOptions extends CallerContext {
  /** Defaults to the namespace default. */
  readonly ttlMs?: DurationMs;
  /** Extra time after `ttlMs` during which the entry is *stale-servable*. Enables SWR / stale-if-error. */
  readonly staleTtlMs?: DurationMs;
  readonly tags?: readonly Tag[];
  /** ±ratio applied to TTL to de-synchronise expiries (0.1 = ±10%). Prevents expiry stampedes. */
  readonly ttlJitterRatio?: number;
  /** Eviction weight override. */
  readonly cost?: number;
  readonly condition?: WriteCondition;
  /** Restrict writing to specific tiers by name. */
  readonly tiers?: readonly string[];
  readonly failureMode?: FailureMode;
}

/** Controls a `getOrFetch` call. */
export interface FetchOptions extends ReadOptions, WriteOptions {
  /** Breaker/telemetry identity of the upstream (`'orders-db'`). **Required in practice**: unnamed origins share one breaker. */
  readonly origin?: string;
  readonly coalesce?: CoalescingScope;
  /** Serve stale immediately and refresh in the background. */
  readonly staleWhileRevalidate?: boolean;
  /**
   * Probabilistic early refresh (XFetch). Refresh begins *before* expiry with probability rising
   * as expiry nears: `now - delta*beta*ln(rand) ≥ expiry`. 1.0 is a sensible default.
   */
  readonly earlyRefreshBeta?: number;
  /** Per-attempt origin timeout (distinct from caller `timeoutMs`, which bounds the whole call). */
  readonly fetchTimeoutMs?: DurationMs;
  readonly resilience?: ResilienceProfile;
  /** Cache `notFound` results for this long. Absent = don't negative-cache. */
  readonly negativeTtlMs?: DurationMs;
  /** Fallback chain used when the origin (or cache) fails. */
  readonly fallback?: readonly FallbackStrategy<never>[];
  /** Cluster-scope coalescing: max wait for the lock holder's result before fetching anyway. */
  readonly lockWaitMs?: DurationMs;
}

/** Passed to every fetcher. */
export interface FetchContext<T> {
  readonly key: LogicalKey;
  /**
   * **MUST be forwarded** to the underlying I/O (`fetch(url,{signal})`, DB driver cancel, etc.).
   * Fires on: all waiters aborted, deadline, per-attempt timeout, open breaker, engine shutdown.
   */
  readonly signal: AbortSignal;
  /** 1-based attempt number (retries). */
  readonly attempt: number;
  /** Previous (stale) value, if any — enables conditional fetches (ETag / If-Modified-Since). */
  readonly stale?: { readonly value: T; readonly meta: EntryMeta };
  readonly deadline?: EpochMs;
  readonly op: OperationContext;
}

/**
 * What a fetcher returns. Explicit wrapper (not a bare `T`) so `null`/`undefined` are
 * never ambiguous and per-result cache overrides are possible.
 */
export type FetchResult<T> =
  | { readonly kind: 'value'; readonly value: T; readonly ttlMs?: DurationMs; readonly staleTtlMs?: DurationMs; readonly tags?: readonly Tag[] }
  /** Origin says "no such thing". Cached negatively if `negativeTtlMs` set. */
  | { readonly kind: 'not-found' }
  /** Return a value to the caller but DO NOT cache it (e.g. partial/degraded origin response). */
  | { readonly kind: 'uncacheable'; readonly value: T };

export type Fetcher<T> = (ctx: FetchContext<T>) => Promise<FetchResult<T>>;

/** Batch loader: one origin round-trip for all missing keys. Missing keys in the map = not-found. */
export type BatchFetcher<T> = (
  keys: readonly LogicalKey[],
  ctx: Omit<FetchContext<T>, 'key' | 'stale' | 'attempt'>,
) => Promise<ReadonlyMap<LogicalKey, FetchResult<T>>>;

/** Helper constructors (declared only). */
export declare function Fetched<T>(value: T, overrides?: Omit<Extract<FetchResult<T>, { kind: 'value' }>, 'kind' | 'value'>): FetchResult<T>;
export declare function NotFound<T = never>(): FetchResult<T>;
export declare function Uncacheable<T>(value: T): FetchResult<T>;

/** Per-key results of batch operations. Partial failure is reported, not thrown (unless `fail-closed`). */
export interface BatchReadResult<T> {
  readonly entries: ReadonlyMap<LogicalKey, CacheLookup<T>>;
  readonly errors: ReadonlyMap<LogicalKey, CacheError>;
}

export interface BatchWriteResult {
  readonly stored: readonly LogicalKey[];
  readonly rejected: ReadonlyMap<LogicalKey, WriteOutcome['reason'] | CacheError>;
}

/** Read-modify-write. Receives the current value (or `undefined`); returns the next one or `undefined` to delete. */
export type Updater<T> = (current: T | undefined, meta: EntryMeta | undefined) => Awaitable<T | undefined>;

/**
 * # Type-safe, namespace-bound cache handle.
 *
 * Obtained from {@link ICacheEngine.namespace}. `T` is enforced at compile time AND
 * runtime (schema). All methods:
 * - accept per-call `signal`/`timeoutMs` through options,
 * - are safe to call concurrently,
 * - never expose adapters, bytes, hooks or physical keys,
 * - honour `FailureMode` (default `fail-open`: infra errors become misses/no-ops + telemetry).
 *
 * @typeParam T Value type stored in this namespace.
 */
export interface ITypedCache<T> {
  readonly namespace: string;

  // ── Single-key operations ─────────────────────────────────────────────────

  /** Convenience read. Returns `undefined` for miss/negative/stale-when-not-allowed. */
  get(key: LogicalKey, options?: ReadOptions): Promise<T | undefined>;

  /** Full read with status, metadata and provenance. Prefer when you need to distinguish stale/negative. */
  lookup(key: LogicalKey, options?: ReadOptions): Promise<CacheLookup<T>>;

  /** Cheap existence check (no deserialization, no payload transfer where possible). */
  has(key: LogicalKey, options?: ReadOptions): Promise<boolean>;

  /** Validates (schema) → serializes → applies hooks → writes through the tier policy. */
  set(key: LogicalKey, value: T, options?: WriteOptions): Promise<WriteOutcome>;

  /** Removes the key from all tiers and announces it cluster-wide. @returns whether anything was removed. */
  delete(key: LogicalKey, options?: CallerContext): Promise<boolean>;

  /** Extend TTL without rewriting. */
  touch(key: LogicalKey, ttlMs: DurationMs, options?: CallerContext): Promise<boolean>;

  // ── Batch operations ──────────────────────────────────────────────────────

  /** One adapter round-trip per tier (chunked by `ExecutionPolicy.batchChunkSize`). Duplicate keys are de-duplicated. */
  getMany(keys: readonly LogicalKey[], options?: ReadOptions): Promise<BatchReadResult<T>>;
  setMany(entries: ReadonlyMap<LogicalKey, T> | Iterable<readonly [LogicalKey, T]>, options?: WriteOptions): Promise<BatchWriteResult>;
  deleteMany(keys: readonly LogicalKey[], options?: CallerContext): Promise<number>;

  // ── Read-through & compute ────────────────────────────────────────────────

  /**
   * **Read-through with full protection.** On miss: coalesce (single-flight) → breaker → retry →
   * timeout → `fetcher(ctx)` → validate → store → return.
   *
   * Guarantees:
   * - At most one concurrent origin call per key per `coalesce` scope.
   * - Caller abort rejects only that caller; origin work is cancelled when no waiters remain.
   * - Origin failure ⇒ fallback chain (default `[stale-if-error]`) before surfacing an error.
   * - Fetch results are never cached if the call was aborted or the lease/fencing check fails.
   *
   * @example
   * ```ts
   * const user = await users.getOrFetch('42',
   *   ({ signal }) => db.users.find(42, { signal }).then(u => u ? fetched(u) : notFound()),
   *   { origin: 'users-db', ttlMs: 60_000, staleTtlMs: 300_000, staleWhileRevalidate: true,
   *     signal: req.signal, tags: ['user:42'] });
   * ```
   */
  getOrFetch(key: LogicalKey, fetcher: Fetcher<T>, options?: FetchOptions): Promise<T | undefined>;

  /** As {@link getOrFetch} but returns full {@link CacheLookup} (status + provenance). */
  getOrFetchEntry(key: LogicalKey, fetcher: Fetcher<T>, options?: FetchOptions): Promise<CacheLookup<T>>;

  /** Batch read-through: only *missing* keys reach `fetcher`, in a single call (N+1 killer). */
  getOrFetchMany(keys: readonly LogicalKey[], fetcher: BatchFetcher<T>, options?: FetchOptions): Promise<BatchReadResult<T>>;

  /** Force-refresh now (ignores current freshness), still coalesced and protected. */
  refresh(key: LogicalKey, fetcher: Fetcher<T>, options?: FetchOptions): Promise<CacheLookup<T>>;

  /**
   * Atomic read-modify-write using CAS when the adapter supports it, else a lock (cluster) / keyed mutex (process).
   * Retries on `CAS_CONFLICT` up to a bounded limit, then throws.
   */
  update(key: LogicalKey, updater: Updater<T>, options?: WriteOptions): Promise<T | undefined>;

  /** Wrap a function with read-through caching. Key derived by `keyFn`. */
  memoize<A extends readonly unknown[]>(
    fn: (...args: [...A, FetchContext<T>]) => Promise<FetchResult<T>>,
    keyFn: (...args: A) => LogicalKey,
    defaults?: FetchOptions,
  ): (...args: A) => Promise<T | undefined>;

  // ── Invalidation ──────────────────────────────────────────────────────────

  /** Invalidate every entry carrying `tag` in this namespace (native index or epoch bump) and broadcast. */
  invalidateByTag(tag: Tag, options?: CallerContext): Promise<void>;
  /** Invalidate the whole namespace (O(1) epoch bump when available). */
  clear(options?: CallerContext): Promise<void>;

  // ── Scoping ───────────────────────────────────────────────────────────────

  /** Derive a handle that defaults `tenantId` (and thus isolates keys). Cheap; no I/O. */
  forTenant(tenantId: string): ITypedCache<T>;
  /** Derive a handle with different defaults (TTL, fallback…). Cheap; no I/O. */
  withDefaults(defaults: Partial<NamespaceDefaults>): ITypedCache<T>;
  /**
 * Derives a handle that reads/writes the SAME physical entries (same namespace, version, tenant and
 * defaults) but validates with `schema` and types values as `NewT`. It does NOT register a namespace.
 *
 * Use it to narrow or project a schema in a consumer. Notes:
 * - Writes through the derived handle store the schema's OUTPUT, so a projecting schema that drops
 *   fields will drop them from what is stored.
 * - An incompatible shape change belongs in a new `schemaVersion` (a new namespace), not here.
 */
withSchema<NewT>(schema?: ISchema<NewT>): ITypedCache<NewT>;
}

/** Defaults applied to every operation in a namespace unless overridden per call. */
export interface NamespaceDefaults {
  readonly ttlMs: DurationMs;
  readonly staleTtlMs?: DurationMs;
  readonly ttlJitterRatio?: number;
  readonly negativeTtlMs?: DurationMs;
  readonly coalesce: CoalescingScope;
  readonly failureMode: FailureMode;
  readonly fallback: readonly FallbackStrategy<never>[];
  readonly resilience?: ResilienceProfile;
}



/**
 * Registers a typed namespace — the unit of **type safety, schema versioning,
 * isolation, metrics scoping, and policy**.
 */
export interface NamespaceDefinition<T> {
  readonly name: string;
  /** Bump when `T`'s persisted shape changes; mismatching entries are migrated or ignored. */
  readonly schemaVersion: number;
  readonly schema: ISchema<T>;
  readonly sensitivity?: DataSensitivity;
  readonly serializerId?: string;
  readonly defaults?: Partial<NamespaceDefaults>;
  /** Namespace-specific tiering (e.g. session data: L2 only). Falls back to engine tiering. */
  readonly backend?: ICacheAdapter;
  /** Hooks (by id) enabled for this namespace, in addition to engine-wide hooks. */
  readonly hooks?: readonly string[];
  /** Max serialized size accepted; larger values are rejected with `VALUE_TOO_LARGE`. */
  readonly maxValueBytes?: number;
}

/**
 * `NamespaceDefinition` + tenancy flag. When `true` and `DataSafetyPolicy.enforceTenantIsolation`
 * is on, every operation must carry a tenant id (via `forTenant()` or `CallerContext.tenantId`).
 */
export interface ExtendedNamespaceDefinition<T> extends NamespaceDefinition<T> {
  readonly multiTenant?: boolean;

}

export interface EngineHealth {
  readonly state: EngineState;
  readonly tiers: readonly TierStatus[];
  readonly circuits: readonly CircuitSnapshot[];
  readonly backgroundPending: number;
  readonly distributed?: { readonly busConnected: boolean; readonly lastReconcileAt?: EpochMs };
}

export interface ShutdownOptions {
  /** Max time to drain in-flight ops, SWR refreshes and write-behind queues before aborting them. */
  readonly drainTimeoutMs: DurationMs;
}

/**
 * # The cache engine (controller + gateway).
 *
 * Owns the pipeline, resilience, synchronization, telemetry and lifecycle.
 * Consumers hold {@link ITypedCache}s; only operators hold the engine.
 *
 * Lifecycle:
 * ```text
 *  created ─start()→ starting ─→ ready ⇄ degraded ─shutdown()→ draining ─→ stopped
 * ```
 * - Calls before `ready` fail with `ENGINE_NOT_READY` (or queue if configured).
 * - `shutdown()` stops accepting new work, aborts the engine-wide signal after the drain
 *   timeout, flushes write-behind, stops adapters in reverse start order. Idempotent.
 */
export interface ICacheEngine extends AsyncDisposable {
  readonly state: EngineState;

  start(ctx?: CallerContext): Promise<void>;
  shutdown(options: ShutdownOptions): Promise<void>;

  /** Register (or fetch existing — idempotent for identical definitions) a typed namespace. */
  namespace<T>(definition: NamespaceDefinition<T>): ITypedCache<T>;
  /** Names of registered namespaces. */
  namespaces(): readonly string[];

  /** Invalidate by tag across ALL namespaces. */
  invalidateByTag(tag: Tag, options?: CallerContext): Promise<void>;

  health(ctx?: CallerContext): Promise<EngineHealth>;
  stats(): CacheStatsSnapshot;
  /** Subscribe to domain events (alerting, audit, tests). */
  on(listener: (event: CacheEvent) => void, filter?: { readonly types?: readonly CacheEvent['type'][] }): Unsubscribe;

  /** Operator controls (see §12/§10). */
  readonly ops: {
    setTierEnabled(tier: string, enabled: { read?: boolean; write?: boolean }): void;
    forceOpenCircuit(name: string, reason: string): void;
    resetCircuit(name: string): void;
    reconcile(): Promise<ReconcileReport>;
  };
}

// ════════════════════════════════════════════════════════════════════════════
// §16  DATA SAFETY, CONFIGURATION & COMPOSITION
// ════════════════════════════════════════════════════════════════════════════

/**
 * **Data-safety policy, validated at `start()` — misconfiguration is a startup error, not a runtime surprise.**
 */
export interface DataSafetyPolicy {
  /** Hard cap on serialized payload size across all namespaces. */
  readonly maxValueBytes: number;
  /** Require an integrity seal on every entry (detects tampering and storage corruption). */
  readonly requireIntegrity: boolean;
  /**
   * Hook ids that MUST be in the chain for each sensitivity level.
   * Example: `{ confidential: ['aes-gcm'], restricted: ['aes-gcm'] }`.
   * A namespace declaring `restricted` data without the hook fails startup.
   */
  readonly requiredHooksBySensitivity: Partial<Record<DataSensitivity, readonly string[]>>;
  /** Corrupt/tampered/undecodable entries are deleted and counted instead of re-read forever. */
  readonly quarantinePoison: boolean;
  /** Tenant id must be supplied for namespaces flagged multi-tenant; prevents cross-tenant bleed. */
  readonly enforceTenantIsolation: boolean;
  /**
   * Values from local (isolate-scope) tiers are decoded fresh per read (bytes stored), so callers
   * can never mutate shared cached state. Disable only for deeply-frozen immutable values.
   */
  readonly defensiveCopy: boolean;
  /** Never log/emit raw keys or values. Cannot be disabled in production builds. */
  readonly redactKeysInTelemetry: true;
}

export interface DistributedConfig {
  readonly consistency: ConsistencyModel;
  readonly bus: IInvalidationBus;
  readonly epochs?: IEpochStore;
  readonly reconcileIntervalMs: DurationMs;
  /** Tag invalidation: `native` (adapter index) or `epoch` (lazy, scan-free). */
  readonly tagStrategy: 'native' | 'epoch';
}

/**
 * Resolved collaborators ("kernel"). Produced by the builder, consumed by the engine
 * implementation. Exposed so every piece can be unit-tested or replaced in isolation.
 */
export interface EngineCollaborators {
  readonly backend: ICacheAdapter | ITierOrchestrator;
  readonly keys: IKeyStrategy;
  readonly serializers: ISerializerRegistry;
  readonly hooks: IHookRegistry;
  readonly sync: ISynchronizationProvider;
  readonly breakers: IBreakerRegistry;
  readonly resilience: IResilienceExecutor;
  readonly telemetry: ICacheTelemetry;
  readonly runtime: IRuntimeServices;
  readonly distributed?: IDistributedEvictionCoordinator;
}

export interface CacheEngineConfig {
  /** App/service name — part of the key prefix and telemetry resource. */
  readonly serviceName: string;
  readonly environment: string;
  /** Single adapter OR a tier orchestrator for hybrid caching. */
  readonly backend: ICacheAdapter | ITierOrchestrator;
  readonly serializers?: readonly ISerializer[];
  readonly hooks?: readonly ICacheHook[];
  readonly keyStrategy?: IKeyStrategy;
  readonly synchronization?: ISynchronizationProvider;
  readonly distributed?: DistributedConfig;
  readonly telemetry?: Partial<ICacheTelemetry>;
  readonly runtime?: Partial<IRuntimeServices>;
  readonly execution?: Partial<ExecutionPolicy>;
  readonly safety?: Partial<DataSafetyPolicy>;
  /** Default protection for adapter calls (distinct from per-origin fetch protection). */
  readonly adapterResilience?: ResilienceProfile;
  readonly defaults?: Partial<NamespaceDefaults>;
  /** Engine-wide: what happens when the cache layer fails. */
  readonly failureMode?: FailureMode;
}

/** Fluent composition root. `build()` validates {@link DataSafetyPolicy} and capability compatibility. */
export interface ICacheEngineBuilder {
  backend(backend: ICacheAdapter | ITierOrchestrator): this;
  serializer(serializer: ISerializer): this;
  hook(hook: ICacheHook): this;
  synchronization(provider: ISynchronizationProvider): this;
  distributed(config: DistributedConfig): this;
  telemetry(telemetry: Partial<ICacheTelemetry>): this;
  safety(policy: Partial<DataSafetyPolicy>): this;
  resilience(profile: ResilienceProfile): this;
  /** @throws CacheError `POLICY_VIOLATION` listing every violated rule. */
  build(): ICacheEngine;
}

/** Entry point. */
export declare function createCacheEngine(config: CacheEngineConfig): ICacheEngine;
export declare function cacheEngineBuilder(base: Pick<CacheEngineConfig, 'serviceName' | 'environment'>): ICacheEngineBuilder;

// ════════════════════════════════════════════════════════════════════════════
// §17  IMPLEMENTATION GUIDE  (conformance checklist — comments only)
// ════════════════════════════════════════════════════════════════════════════
//
// SUGGESTED BUILD ORDER (each step independently testable)
//   1. Primitives, errors, OperationContext (signal merging), IClock/IRandom.
//   2. Envelope codec + integrity seal + ISerializer(JSON) + ISchema bridge.
//   3. IKeyStrategy + IKeyRedactor.
//   4. In-memory ICacheAdapter + IEvictableAdapter (LRU → W-TinyLFU) — gives you L1 & a test double.
//   5. Hook pipeline (compression → AES-GCM w/ key-bound AAD → HMAC) with header-recorded chain.
//   6. ISingleFlight (ref-counted abort) + IKeyedMutex.
//   7. ICircuitBreaker + IRetryPolicy + IBulkhead composed in IResilienceExecutor.
//   8. ITypedCache core ops (get/set/delete/has) then batch, then getOrFetch (+SWR, XFetch, negative cache).
//   9. Redis ICacheAdapter implementing Atomic/PubSub/Lock/Taggable capabilities.
//  10. ITierOrchestrator (sequential read + write-through first, others later).
//  11. IInvalidationBus + IEpochStore + IDistributedEvictionCoordinator (+ reconciliation).
//  12. Telemetry bindings (OpenTelemetry) and the in-process stats aggregator.
//  13. ICacheEngineBuilder with startup policy validation.
//
// CONFORMANCE TEST SUITES (ship these with the interfaces)
//   • Adapter suite   : miss semantics, TTL, batch partial failure, abort, concurrency, copy-safety.
//   • Hook suite      : round-trip, ordering mirror, key-binding (swap attack fails), rotation decode.
//   • Single-flight   : N callers → 1 execution; abort one ≠ abort all; abort all → origin aborted.
//   • Breaker suite   : caller aborts never trip; half-open probing; jittered reopen.
//   • Tier suite      : promotion rules, skip open-circuit tier, write-behind overflow, exclusive mode.
//   • Chaos           : lost invalidation message → epoch reconciliation converges within bound.
//   • Poison          : corrupt bytes / wrong key / schema mismatch → quarantine + miss, never a throw.
//
// NON-GOALS (deliberately out of scope for the engine)
//   • Being a database (no queries, no transactions across keys).
//   • Strong cross-node consistency by default (opt-in via ConsistencyModel 'strong' + bypass-local).
//   • Backend-specific tuning (belongs inside adapters).
