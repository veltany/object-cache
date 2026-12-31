import { AdapterCapabilities, AdapterHealth, AdapterWriteOptions, BatchWriteOutcome, CacheKey, CasToken, DurationMs, EncodedEntry, IAtomicAdapter, ICacheAdapter, IScannableAdapter, OperationContext, WriteOutcome } from "./../../types";
/**
 * Enterprise-grade in-memory cache adapter (`MemoryAdapter`).
 *
 * Implements {@link ICacheAdapter}, {@link IAtomicAdapter}, and {@link IScannableAdapter}.
 * Designed for lightning-fast isolate-scoped caching (L1 tier) with native TTL handling,
 * atomic Compare-And-Set (CAS) operations, prefix scanning, and strict data safety
 * guarantees via byte buffer cloning.
 *
 * ### Mandatory Guarantees
 * - **Zero Payload Interpretation**: Stores headers and binary payloads verbatim without decoding.
 * - **Miss Resilience**: Never throws on cache misses; returns `undefined` or omits from results.
 * - **Cancellation Compliance**: Checks `ctx.signal` on every operation and rejects with `'ABORTED'`.
 * - **Data Safety**: Returns fresh copies of byte buffers (`Uint8Array`) on every read.
 *
 * @public
 */
export declare class MemoryAdapter implements ICacheAdapter, IAtomicAdapter, IScannableAdapter {
    private readonly cleanupIntervalMs;
    readonly id: string;
    readonly kind: string;
    readonly capabilities: AdapterCapabilities;
    private store;
    private isRunning;
    private cleanupTimer?;
    private casCounter;
    /**
     * Creates a new instance of `MemoryAdapter`.
     *
     * @param id - Unique stable identifier for the adapter instance (default: `'memory-l1'`).
     * @param cleanupIntervalMs - Interval for background TTL expiration cleanup (default: 5000ms).
     */
    constructor(id?: string, cleanupIntervalMs?: number);
    /**
     * Starts the adapter, initializing background TTL cleanup routines.
     * Idempotent: safe to call multiple times.
     */
    start(ctx: OperationContext): Promise<void>;
    /**
     * Stops the adapter, flushing resources and clearing internal storage.
     * Bounded by operation deadline.
     */
    stop(ctx: OperationContext): Promise<void>;
    /**
     * Evaluates adapter health and operational latency.
     */
    health(ctx: OperationContext): Promise<AdapterHealth>;
    /**
     * Retrieves an encoded cache entry by its physical key.
     * Returns `undefined` on miss or if expired.
     */
    get(key: CacheKey, ctx: OperationContext): Promise<EncodedEntry | undefined>;
    /**
     * Retrieves multiple encoded cache entries in batch.
     * Missing or expired keys are omitted from the returned map.
     */
    getMany(keys: readonly CacheKey[], ctx: OperationContext): Promise<ReadonlyMap<CacheKey, EncodedEntry>>;
    /**
     * Stores an encoded cache entry with write options and condition checks.
     */
    set(key: CacheKey, entry: EncodedEntry, options: AdapterWriteOptions, ctx: OperationContext): Promise<WriteOutcome>;
    /**
     * Stores multiple cache entries in batch.
     */
    setMany(entries: ReadonlyMap<CacheKey, EncodedEntry>, options: AdapterWriteOptions, ctx: OperationContext): Promise<BatchWriteOutcome>;
    /**
     * Deletes a cache entry by key.
     */
    delete(key: CacheKey, ctx: OperationContext): Promise<boolean>;
    /**
     * Deletes multiple cache entries in batch.
     */
    deleteMany(keys: readonly CacheKey[], ctx: OperationContext): Promise<number>;
    /**
     * Checks existence of a key without transferring payload data.
     */
    has(key: CacheKey, ctx: OperationContext): Promise<boolean>;
    /**
     * Extends or replaces remaining TTL without rewriting payload bytes.
     */
    touch(key: CacheKey, ttlMs: DurationMs, ctx: OperationContext): Promise<boolean>;
    /**
     * Atomic Compare-And-Set (CAS) write implementation (`IAtomicAdapter`).
     */
    compareAndSet(key: CacheKey, entry: EncodedEntry, expected: CasToken | null, options: AdapterWriteOptions, ctx: OperationContext): Promise<WriteOutcome>;
    /**
     * Atomic counter implementation (`IAtomicAdapter`).
     */
    increment(key: CacheKey, delta: number, ttlMs: DurationMs | undefined, ctx: OperationContext): Promise<number>;
    /**
     * Scans keys matching a prefix (`IScannableAdapter`).
     */
    scan(prefix: string, options: {
        readonly batchSize?: number;
    }, ctx: OperationContext): AsyncIterable<CacheKey>;
    /**
     * Deletes all entries matching a prefix (`IScannableAdapter`).
     */
    deleteByPrefix(prefix: string, ctx: OperationContext): Promise<number>;
    /**
     * Helper to clone an encoded entry ensuring fresh byte buffers for data safety.
     *
     * @internal
     */
    private cloneEncodedEntry;
    /**
     * Helper to clone a storage record for external reads.
     *
     * @internal
     */
    private cloneRecord;
    /**
     * Background eviction of expired records.
     *
     * @internal
     */
    private evictExpiredEntries;
    /**
     * Checks if operation context is aborted and throws a standardized `CacheError`.
     *
     * @internal
     */
    private checkAborted;
}
//# sourceMappingURL=Memory.Adapter.d.ts.map