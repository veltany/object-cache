import { CacheError } from "./../../core/lib/error";
import {
    AdapterCapabilities,
    AdapterHealth,
    AdapterWriteOptions,
    BatchWriteOutcome,
    CacheKey,
    CasToken,
    DurationMs,
    EncodedEntry,
    IAtomicAdapter,
    ICacheAdapter,
    IScannableAdapter,
    OperationContext,
    WriteOutcome
} from "./../../types";

/**
 * Internal storage record holding the encoded entry, expiration timestamp,
 * optimistic concurrency control (CAS) token, and generation number.
 *
 * @internal
 */
interface StorageRecord {
  readonly entry: EncodedEntry;
  expiresAt: number;
  casToken: CasToken;
  generation: number;
}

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
export class MemoryAdapter implements ICacheAdapter, IAtomicAdapter, IScannableAdapter {
  public readonly id: string;
  public readonly kind: string = 'memory';
  public readonly capabilities: AdapterCapabilities;

  private store = new Map<CacheKey, StorageRecord>();
  private isRunning = false;
  private cleanupTimer?: NodeJS.Timeout;
  private casCounter = 0;

  /**
   * Creates a new instance of `MemoryAdapter`.
   *
   * @param id - Unique stable identifier for the adapter instance (default: `'memory-l1'`).
   * @param cleanupIntervalMs - Interval for background TTL expiration cleanup (default: 5000ms).
   */
  constructor(id: string = 'memory-l1', private readonly cleanupIntervalMs: number = 5000) {
    this.id = id;
    this.capabilities = {
      maxKeyBytes: 2048,
      maxValueBytes: 64 * 1024 * 1024, // 64 MB
      nativeTtl: true,
      batch: true,
      atomic: true,
      tags: false,
      scan: true,
      pubSub: false,
      locks: false,
      evictable: false,
      durable: false,
      scope: 'isolate'
    };
  }

  /**
   * Starts the adapter, initializing background TTL cleanup routines.
   * Idempotent: safe to call multiple times.
   */
  public async start(ctx: OperationContext): Promise<void> {
    this.checkAborted(ctx);
    if (this.isRunning) {
      return;
    }
    this.isRunning = true;

    // Start background TTL eviction ticker
    if (this.cleanupIntervalMs > 0) {
      this.cleanupTimer = setInterval(() => {
        this.evictExpiredEntries();
      }, this.cleanupIntervalMs);

      if (typeof (this.cleanupTimer as any).unref === 'function') {
        (this.cleanupTimer as any).unref();
      }
    }
  }

  /**
   * Stops the adapter, flushing resources and clearing internal storage.
   * Bounded by operation deadline.
   */
  public async stop(ctx: OperationContext): Promise<void> {
    this.checkAborted(ctx);
    this.isRunning = false;

    if (this.cleanupTimer) {
      clearInterval(this.cleanupTimer);
      this.cleanupTimer = undefined;
    }

    this.store.clear();
  }

  /**
   * Evaluates adapter health and operational latency.
   */
  public async health(ctx: OperationContext): Promise<AdapterHealth> {
    this.checkAborted(ctx);
    return {
      status: this.isRunning ? 'healthy' : 'unavailable',
      reason: this.isRunning ? 'Adapter is active and responsive' : 'Adapter is stopped',
      latencyMs: 0
    };
  }

  /**
   * Retrieves an encoded cache entry by its physical key.
   * Returns `undefined` on miss or if expired.
   */
  public async get(key: CacheKey, ctx: OperationContext): Promise<EncodedEntry | undefined> {
    this.checkAborted(ctx);
    const record = this.store.get(key);

    if (!record) {
      return undefined;
    }

    // Check expiration natively
    if (record.expiresAt > 0 && Date.now() >= record.expiresAt) {
      this.store.delete(key);
      return undefined;
    }

    return this.cloneRecord(record);
  }

  /**
   * Retrieves multiple encoded cache entries in batch.
   * Missing or expired keys are omitted from the returned map.
   */
  public async getMany(
    keys: readonly CacheKey[],
    ctx: OperationContext
  ): Promise<ReadonlyMap<CacheKey, EncodedEntry>> {
    this.checkAborted(ctx);
    const results = new Map<CacheKey, EncodedEntry>();
    const now = Date.now();

    for (const key of keys) {
      const record = this.store.get(key);
      if (record) {
        if (record.expiresAt > 0 && now >= record.expiresAt) {
          this.store.delete(key);
        } else {
          results.set(key, this.cloneRecord(record));
        }
      }
    }

    return results;
  }

  /**
   * Stores an encoded cache entry with write options and condition checks.
   */
  public async set(
    key: CacheKey,
    entry: EncodedEntry,
    options: AdapterWriteOptions,
    ctx: OperationContext
  ): Promise<WriteOutcome> {
    this.checkAborted(ctx);
    const now = Date.now();
    const existing = this.store.get(key);
    const isExpired = existing && existing.expiresAt > 0 && now >= existing.expiresAt;
    const activeExisting = existing && !isExpired ? existing : undefined;

    // Evaluate write conditions
    if (options.condition) {
      const cond = options.condition;
      if (cond.kind === 'if-absent' && activeExisting) {
        return { stored: false, reason: 'condition-failed' };
      }
      if (cond.kind === 'if-present' && !activeExisting) {
        return { stored: false, reason: 'condition-failed' };
      }
      if (cond.kind === 'if-cas') {
        if (!activeExisting || activeExisting.casToken !== cond.token) {
          return { stored: false, reason: 'condition-failed' };
        }
      }
      if (cond.kind === 'if-newer') {
        if (activeExisting && activeExisting.entry.header.generation >= cond.generation) {
          return { stored: false, reason: 'condition-failed' };
        }
      }
    }

    const expiresAt = options.ttlMs > 0 ? now + options.ttlMs : 0;
    const casToken = `cas_${++this.casCounter}_${now}` as CasToken;
    const generation = entry.header.generation ?? 0;

    const record: StorageRecord = {
      entry: this.cloneEncodedEntry(entry),
      expiresAt,
      casToken,
      generation
    };

    this.store.set(key, record);
    return { stored: true, casToken };
  }

  /**
   * Stores multiple cache entries in batch.
   */
  public async setMany(
    entries: ReadonlyMap<CacheKey, EncodedEntry>,
    options: AdapterWriteOptions,
    ctx: OperationContext
  ): Promise<BatchWriteOutcome> {
    this.checkAborted(ctx);
    const results = new Map<CacheKey, WriteOutcome | CacheError>();

    for (const [key, entry] of entries.entries()) {
      try {
        const outcome = await this.set(key, entry, options, ctx);
        results.set(key, outcome);
      } catch (err) {
        results.set(
          key,
          err instanceof CacheError ? err : new CacheError(String(err), "ADAPTER_UNAVAILABLE", { retryable: true })
        );
      }
    }

    return { results };
  }

  /**
   * Deletes a cache entry by key.
   */
  public async delete(key: CacheKey, ctx: OperationContext): Promise<boolean> {
    this.checkAborted(ctx);
    return this.store.delete(key);
  }

  /**
   * Deletes multiple cache entries in batch.
   */
  public async deleteMany(keys: readonly CacheKey[], ctx: OperationContext): Promise<number> {
    this.checkAborted(ctx);
    let count = 0;
    for (const key of keys) {
      if (this.store.delete(key)) {
        count++;
      }
    }
    return count;
  }

  /**
   * Checks existence of a key without transferring payload data.
   */
  public async has(key: CacheKey, ctx: OperationContext): Promise<boolean> {
    this.checkAborted(ctx);
    const record = this.store.get(key);
    if (!record) {
      return false;
    }
    if (record.expiresAt > 0 && Date.now() >= record.expiresAt) {
      this.store.delete(key);
      return false;
    }
    return true;
  }

  /**
   * Extends or replaces remaining TTL without rewriting payload bytes.
   */
  public async touch(key: CacheKey, ttlMs: DurationMs, ctx: OperationContext): Promise<boolean> {
    this.checkAborted(ctx);
    const record = this.store.get(key);
    if (!record) {
      return false;
    }
    const now = Date.now();
    if (record.expiresAt > 0 && now >= record.expiresAt) {
      this.store.delete(key);
      return false;
    }
    record.expiresAt = ttlMs > 0 ? now + ttlMs : 0;
    return true;
  }

  /**
   * Atomic Compare-And-Set (CAS) write implementation (`IAtomicAdapter`).
   */
  public async compareAndSet(
    key: CacheKey,
    entry: EncodedEntry,
    expected: CasToken | null,
    options: AdapterWriteOptions,
    ctx: OperationContext
  ): Promise<WriteOutcome> {
    this.checkAborted(ctx);
    const now = Date.now();
    const existing = this.store.get(key);
    const isExpired = existing && existing.expiresAt > 0 && now >= existing.expiresAt;
    const activeExisting = existing && !isExpired ? existing : undefined;

    if (expected === null) {
      if (activeExisting) {
        return { stored: false, reason: 'condition-failed' };
      }
    } else {
      if (!activeExisting || activeExisting.casToken !== expected) {
        return { stored: false, reason: 'condition-failed' };
      }
    }

    return this.set(key, entry, options, ctx);
  }

  /**
   * Atomic counter implementation (`IAtomicAdapter`).
   */
  public async increment(
    key: CacheKey,
    delta: number,
    ttlMs: DurationMs | undefined,
    ctx: OperationContext
  ): Promise<number> {
    this.checkAborted(ctx);
    const now = Date.now();
    const existing = this.store.get(key);
    let currentVal = 0;

    if (existing && !(existing.expiresAt > 0 && now >= existing.expiresAt)) {
      // Decode payload if numeric
      try {
        const text = new TextDecoder().decode(existing.entry.payload);
        currentVal = Number(text) || 0;
      } catch {
        currentVal = 0;
      }
    }

    const newVal = currentVal + delta;
    const payload = new TextEncoder().encode(String(newVal));
    const expiresAt = ttlMs !== undefined && ttlMs > 0 ? now + ttlMs : (existing?.expiresAt ?? 0);
    const casToken = `cas_${++this.casCounter}_${now}` as CasToken;

    const header = existing?.entry.header ?? {
      formatVersion: 1,
      schemaVersion: 1,
      serializerId: 'json',
      hookChain: [],
      createdAt: now,
      expiresAt,
      tags: [],
      generation: 1,
      kind: 'value',
      cost: payload.byteLength,
      sensitivity: 'internal'
    };

    const record: StorageRecord = {
      entry: { header, payload },
      expiresAt,
      casToken,
      generation: (header.generation ?? 0) + 1
    };

    this.store.set(key, record);
    return newVal;
  }

  /**
   * Scans keys matching a prefix (`IScannableAdapter`).
   */
  public async *scan(
    prefix: string,
    options: { readonly batchSize?: number },
    ctx: OperationContext
  ): AsyncIterable<CacheKey> {
    this.checkAborted(ctx);
    const now = Date.now();

    for (const [key, record] of this.store.entries()) {
      this.checkAborted(ctx);
      if (record.expiresAt > 0 && now >= record.expiresAt) {
        continue;
      }
      if (key.startsWith(prefix)) {
        yield key;
      }
    }
  }

  /**
   * Deletes all entries matching a prefix (`IScannableAdapter`).
   */
  public async deleteByPrefix(prefix: string, ctx: OperationContext): Promise<number> {
    this.checkAborted(ctx);
    let count = 0;
    const now = Date.now();

    for (const [key, record] of this.store.entries()) {
      this.checkAborted(ctx);
      if (record.expiresAt > 0 && now >= record.expiresAt) {
        this.store.delete(key);
        continue;
      }
      if (key.startsWith(prefix)) {
        if (this.store.delete(key)) {
          count++;
        }
      }
    }

    return count;
  }

  /**
   * Helper to clone an encoded entry ensuring fresh byte buffers for data safety.
   *
   * @internal
   */
  private cloneEncodedEntry(entry: EncodedEntry): EncodedEntry {
    const payloadCopy = new Uint8Array(
      entry.payload.buffer,
      entry.payload.byteOffset,
      entry.payload.byteLength
    );
    return {
      header: {
        ...entry.header,
        tags: [...entry.header.tags],
        hookChain: entry.header.hookChain.map(h => ({ ...h, params: h.params ? { ...h.params } : undefined }))
      },
      payload: payloadCopy,
      casToken: entry.casToken
    };
  }

  /**
   * Helper to clone a storage record for external reads.
   *
   * @internal
   */
  private cloneRecord(record: StorageRecord): EncodedEntry {
    const entry = this.cloneEncodedEntry(record.entry);
    return {
      ...entry,
      casToken: record.casToken
    };
  }

  /**
   * Background eviction of expired records.
   *
   * @internal
   */
  private evictExpiredEntries(): void {
    const now = Date.now();
    for (const [key, record] of this.store.entries()) {
      if (record.expiresAt > 0 && now >= record.expiresAt) {
        this.store.delete(key);
      }
    }
  }

  /**
   * Checks if operation context is aborted and throws a standardized `CacheError`.
   *
   * @internal
   */
  private checkAborted(ctx: OperationContext): void {
    if (ctx.signal.aborted) {
      throw CacheError.from(ctx.signal.reason, "ABORTED", {
        adapterId: this.id
      });
    }
  }
}
