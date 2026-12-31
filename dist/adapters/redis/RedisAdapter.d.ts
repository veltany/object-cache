import type { ClusterNode, ClusterOptions, RedisOptions } from 'ioredis';
import { Cluster, Redis } from 'ioredis';
import type { AdapterCapabilities, AdapterHealth, AdapterWriteOptions, BatchWriteOutcome, Bytes, CacheKey, CasToken, DurationMs, EncodedEntry, IAtomicAdapter, IFencedLease, ILockAdapter, IPubSubAdapter, IScannableAdapter, ITaggableAdapter, LockOptions, OperationContext, Tag, Unsubscribe, WriteOutcome } from './../../types';
export interface RedisAdapterOptions {
    /** Adapter id (metrics label / breaker name). Default `'redis'`. */
    readonly id?: string;
    /**
     * Connection — provide AT MOST one of the following (none ⇒ `localhost:6379`):
     * - `client`: an existing ioredis `Redis`/`Cluster`. The adapter does NOT own it (never quits it).
     * - `url` (+ optional `redis` options): the adapter creates and owns a standalone client.
     * - `cluster`: the adapter creates and owns a Redis Cluster client.
     */
    readonly client?: Redis | Cluster;
    readonly url?: string;
    readonly redis?: RedisOptions;
    readonly cluster?: {
        readonly nodes: ClusterNode[];
        readonly options?: ClusterOptions;
    };
    /** Namespaces every key this adapter writes. Must NOT contain `{` or `}` (Cluster hash tags). Default `'oc:'`. */
    readonly keyPrefix?: string;
    /** Values larger than this are refused with `{stored:false, reason:'too-large'}`. Default 16 MiB. */
    readonly maxValueBytes?: number;
    /** Declare `true` only if your Redis persists (AOF/RDB) and you rely on it. Informational. */
    readonly durable?: boolean;
    /** PING latency above which `health()` reports `degraded`. Default 250 ms. */
    readonly degradedLatencyMs?: number;
    /** Retention of lock fencing counters (must exceed any lease TTL). Default 24 h. */
    readonly fenceTtlMs?: number;
    /** Compute `casToken`s (SHA-1 of the stored frame) on reads/writes. Disable if you never use CAS. Default `true`. */
    readonly computeCasTokens?: boolean;
    /** Receives non-fatal diagnostics (corrupt frames, subscriber errors…). Never receives keys' values. */
    readonly onWarning?: (message: string, error?: unknown) => void;
}
/**
 * Redis backend for the object cache (L2 / shared tier). Works with standalone Redis, Sentinel-backed
 * clients, and Redis Cluster (every command is single-key or explicitly fanned out per key/node).
 *
 * ### Capabilities
 * `atomic` (CAS via content-hash tokens + atomic counters) · `tags` (server-side tag index) ·
 * `scan` (cursor based, all cluster masters) · `pubSub` (dedicated subscriber connection) ·
 * `locks` (fenced leases with auto-renew) · native TTL · batch.
 *
 * ### Storage layout (all under `keyPrefix`)
 * `d:<key>` entries · `i:tag:<tag>` tag indexes (sets of keys) · `n:<key>` counters ·
 * `l:{h}:<res>` / `f:{h}:<res>` lock + fencing counter (share a hash tag ⇒ same slot) · `c:<channel>` pub/sub.
 *
 * ### Contract notes
 * - Payloads are stored verbatim; only the adapter's own framing is parsed. A frame that cannot be parsed
 *   is treated as a miss and unlinked (self-healing), with a warning.
 * - No internal retries or breakers (the engine owns resilience). Owned clients are created with
 *   `maxRetriesPerRequest: 1` and a command timeout so outages surface quickly; reconnection stays automatic.
 * - Tag index entries are written BEFORE the entry itself, so an interrupted write can leave an orphaned
 *   index member (harmless) but never an untagged entry (which could escape invalidation).
 * - `scan` may yield a key more than once (Redis SCAN semantics); consumers must be idempotent.
 * - Do not configure ioredis' own `keyPrefix` on injected clients (it does not apply to SCAN patterns).
 *
 * @example
 * ```ts
 * const l2 = new RedisAdapter({ url: process.env.REDIS_URL, keyPrefix: 'myapp:' });
 * ```
 */
export declare class RedisAdapter implements IAtomicAdapter, ITaggableAdapter, IScannableAdapter, IPubSubAdapter, ILockAdapter {
    readonly id: string;
    readonly kind = "redis";
    readonly capabilities: AdapterCapabilities;
    private readonly c;
    private readonly owned;
    private readonly isCluster;
    private readonly prefix;
    private readonly maxValueBytes;
    private readonly degradedLatencyMs;
    private readonly fenceTtlMs;
    private readonly withTokens;
    private readonly warn;
    private readonly now;
    private started;
    private stopped;
    private sub?;
    private readonly handlers;
    private readonly leases;
    constructor(options?: RedisAdapterOptions);
    /** Idempotent. Connects (when lazy) and verifies the server answers PING. */
    start(ctx: OperationContext): Promise<void>;
    /** Idempotent. Releases leases, closes the subscriber, and quits an OWNED client (never an injected one). */
    stop(ctx: OperationContext): Promise<void>;
    /** PING round-trip; `degraded` when slow or the connection is not `ready`. Never throws. */
    health(ctx: OperationContext): Promise<AdapterHealth>;
    get(key: CacheKey, ctx: OperationContext): Promise<EncodedEntry | undefined>;
    getMany(keys: readonly CacheKey[], ctx: OperationContext): Promise<ReadonlyMap<CacheKey, EncodedEntry>>;
    set(key: CacheKey, entry: EncodedEntry, options: AdapterWriteOptions, ctx: OperationContext): Promise<WriteOutcome>;
    setMany(entries: ReadonlyMap<CacheKey, EncodedEntry>, options: AdapterWriteOptions, ctx: OperationContext): Promise<BatchWriteOutcome>;
    delete(key: CacheKey, ctx: OperationContext): Promise<boolean>;
    deleteMany(keys: readonly CacheKey[], ctx: OperationContext): Promise<number>;
    has(key: CacheKey, ctx: OperationContext): Promise<boolean>;
    /** Replaces the Redis TTL only. (The entry header's logical expiry is the engine's concern.) */
    touch(key: CacheKey, ttlMs: DurationMs, ctx: OperationContext): Promise<boolean>;
    /**
     * Writes only if the stored entry still has the `expected` token (`null` ⇒ the key must not exist).
     * Tokens are the SHA-1 of the stored frame, so they need no extra keys and survive restarts.
     */
    compareAndSet(key: CacheKey, entry: EncodedEntry, expected: CasToken | null, options: AdapterWriteOptions, ctx: OperationContext): Promise<WriteOutcome>;
    /** Atomic counter in its own key space (never mixed with enveloped entries). */
    increment(key: CacheKey, delta: number, ttlMs: DurationMs | undefined, ctx: OperationContext): Promise<number>;
    /** Deletes every entry carrying `tag` whose key starts with `namespacePrefix`. Returns entries removed. */
    deleteByTag(tag: Tag, namespacePrefix: string, ctx: OperationContext): Promise<number>;
    scan(prefix: string, options: {
        readonly batchSize?: number;
    }, ctx: OperationContext): AsyncIterable<CacheKey>;
    deleteByPrefix(prefix: string, ctx: OperationContext): Promise<number>;
    publish(channel: string, message: Bytes, ctx: OperationContext): Promise<void>;
    /** Handlers are isolated (a throwing handler never affects others). ioredis re-subscribes after reconnects. */
    subscribe(channel: string, handler: (message: Bytes) => void): Promise<Unsubscribe>;
    /**
     * Single-instance lease lock (SET NX PX) with a monotonically increasing fencing token. Pair the token
     * with `WriteCondition{kind:'if-newer'}` or check `lease.lost` before writing. For stronger guarantees
     * across failovers use a Redlock-style multi-instance quorum — this is the standard single-Redis lock.
     *
     * @returns `undefined` when the lock was not acquired within `waitMs` (not an error).
     */
    acquireLock(resource: string, options: LockOptions, ctx: OperationContext): Promise<IFencedLease | undefined>;
    private write;
    /** Parses a frame; an unreadable frame is a miss (and is unlinked so it cannot fail forever). */
    private parse;
    private subscriber;
    /** Runs a Redis operation: honours the abort signal and maps every failure to a `CacheError`. */
    private call;
    private fail;
    private policy;
    private ttl;
    private checked;
    private dk;
    private nk;
    private tk;
    private ch;
    /** Lock and fencing keys share a hash tag so the two-key script is valid in Redis Cluster. */
    private lockKeys;
}
//# sourceMappingURL=RedisAdapter.d.ts.map