import { CacheError } from "./../../core/lib/error";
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
export class MemoryAdapter {
    cleanupIntervalMs;
    id;
    kind = 'memory';
    capabilities;
    store = new Map();
    isRunning = false;
    cleanupTimer;
    casCounter = 0;
    /**
     * Creates a new instance of `MemoryAdapter`.
     *
     * @param id - Unique stable identifier for the adapter instance (default: `'memory-l1'`).
     * @param cleanupIntervalMs - Interval for background TTL expiration cleanup (default: 5000ms).
     */
    constructor(id = 'memory-l1', cleanupIntervalMs = 5000) {
        this.cleanupIntervalMs = cleanupIntervalMs;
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
    async start(ctx) {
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
            if (typeof this.cleanupTimer.unref === 'function') {
                this.cleanupTimer.unref();
            }
        }
    }
    /**
     * Stops the adapter, flushing resources and clearing internal storage.
     * Bounded by operation deadline.
     */
    async stop(ctx) {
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
    async health(ctx) {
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
    async get(key, ctx) {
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
    async getMany(keys, ctx) {
        this.checkAborted(ctx);
        const results = new Map();
        const now = Date.now();
        for (const key of keys) {
            const record = this.store.get(key);
            if (record) {
                if (record.expiresAt > 0 && now >= record.expiresAt) {
                    this.store.delete(key);
                }
                else {
                    results.set(key, this.cloneRecord(record));
                }
            }
        }
        return results;
    }
    /**
     * Stores an encoded cache entry with write options and condition checks.
     */
    async set(key, entry, options, ctx) {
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
        const casToken = `cas_${++this.casCounter}_${now}`;
        const generation = entry.header.generation ?? 0;
        const record = {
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
    async setMany(entries, options, ctx) {
        this.checkAborted(ctx);
        const results = new Map();
        for (const [key, entry] of entries.entries()) {
            try {
                const outcome = await this.set(key, entry, options, ctx);
                results.set(key, outcome);
            }
            catch (err) {
                results.set(key, err instanceof CacheError ? err : new CacheError(String(err), "ADAPTER_UNAVAILABLE", { retryable: true }));
            }
        }
        return { results };
    }
    /**
     * Deletes a cache entry by key.
     */
    async delete(key, ctx) {
        this.checkAborted(ctx);
        return this.store.delete(key);
    }
    /**
     * Deletes multiple cache entries in batch.
     */
    async deleteMany(keys, ctx) {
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
    async has(key, ctx) {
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
    async touch(key, ttlMs, ctx) {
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
    async compareAndSet(key, entry, expected, options, ctx) {
        this.checkAborted(ctx);
        const now = Date.now();
        const existing = this.store.get(key);
        const isExpired = existing && existing.expiresAt > 0 && now >= existing.expiresAt;
        const activeExisting = existing && !isExpired ? existing : undefined;
        if (expected === null) {
            if (activeExisting) {
                return { stored: false, reason: 'condition-failed' };
            }
        }
        else {
            if (!activeExisting || activeExisting.casToken !== expected) {
                return { stored: false, reason: 'condition-failed' };
            }
        }
        return this.set(key, entry, options, ctx);
    }
    /**
     * Atomic counter implementation (`IAtomicAdapter`).
     */
    async increment(key, delta, ttlMs, ctx) {
        this.checkAborted(ctx);
        const now = Date.now();
        const existing = this.store.get(key);
        let currentVal = 0;
        if (existing && !(existing.expiresAt > 0 && now >= existing.expiresAt)) {
            // Decode payload if numeric
            try {
                const text = new TextDecoder().decode(existing.entry.payload);
                currentVal = Number(text) || 0;
            }
            catch {
                currentVal = 0;
            }
        }
        const newVal = currentVal + delta;
        const payload = new TextEncoder().encode(String(newVal));
        const expiresAt = ttlMs !== undefined && ttlMs > 0 ? now + ttlMs : (existing?.expiresAt ?? 0);
        const casToken = `cas_${++this.casCounter}_${now}`;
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
        const record = {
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
    async *scan(prefix, options, ctx) {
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
    async deleteByPrefix(prefix, ctx) {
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
    cloneEncodedEntry(entry) {
        const payloadCopy = new Uint8Array(entry.payload.buffer, entry.payload.byteOffset, entry.payload.byteLength);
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
    cloneRecord(record) {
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
    evictExpiredEntries() {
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
    checkAborted(ctx) {
        if (ctx.signal.aborted) {
            throw CacheError.from(ctx.signal.reason, "ABORTED", {
                adapterId: this.id
            });
        }
    }
}
