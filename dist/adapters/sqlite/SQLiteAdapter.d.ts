import type { AdapterCapabilities, AdapterHealth, AdapterWriteOptions, BatchWriteOutcome, CacheKey, CasToken, DurationMs, EncodedEntry, IAtomicAdapter, IScannableAdapter, ITaggableAdapter, OperationContext, Tag, WriteOutcome } from './../../types';
export type SQLValue = null | number | bigint | string | Uint8Array;
export interface SQLiteStatement {
    run(...params: SQLValue[]): {
        changes: number | bigint;
    };
    get(...params: SQLValue[]): Record<string, unknown> | undefined;
    all(...params: SQLValue[]): Array<Record<string, unknown>>;
}
export interface SQLiteDatabase {
    prepare(sql: string): SQLiteStatement;
    exec(sql: string): void;
    close(): void;
}
/** Opens databases. `better-sqlite3` instances already satisfy {@link SQLiteDatabase}. */
export interface SQLiteDriver {
    readonly name: string;
    open(path: string): SQLiteDatabase | Promise<SQLiteDatabase>;
}
/**
 * Default driver: Node's built-in `node:sqlite` (Node ≥ 22.5; unflagged from 22.13/23.4).
 * Imported lazily so this module still loads on older runtimes, and with bundler-ignore hints so
 * Next.js/webpack/turbopack leave the specifier alone.
 */
export declare const nodeSqliteDriver: SQLiteDriver;
export interface SQLiteAdapterOptions {
    /** Adapter id (metrics label / breaker name). Default `'sqlite'`. */
    readonly id?: string;
    /** Database file, or `':memory:'` (default) for a private in-process database. Parent dirs are created. */
    readonly path?: string;
    /** Engine to use. Default: Node's built-in `node:sqlite`. */
    readonly driver?: SQLiteDriver;
    /** Table-name prefix; lets several adapters share one file. Default `'oc_'`. */
    readonly tablePrefix?: string;
    /** Values larger than this are refused (`too-large`). Default 32 MiB. */
    readonly maxValueBytes?: number;
    /**
     * Soft cap on database size (bytes, excluding free pages). Enforced during maintenance by evicting
     * the entries closest to expiry first. Default: unbounded.
     */
    readonly maxBytes?: number;
    /** Interval of the background maintenance loop (expired-row purge, size cap). `0` disables. Default 60 s. */
    readonly purgeIntervalMs?: number;
    /** Rows deleted per maintenance batch (bounds event-loop stalls). Default 2000. */
    readonly purgeBatchSize?: number;
    /** SQLite page cache (KiB). Default 65 536 (64 MiB). */
    readonly cacheSizeKiB?: number;
    /** Memory-mapped I/O window (bytes) for fast reads. Default 256 MiB. `0` disables. */
    readonly mmapBytes?: number;
    /** How long a writer waits on another process's lock. Default 5000 ms. */
    readonly busyTimeoutMs?: number;
    /** `NORMAL` (default) is crash-safe in WAL mode and far faster than `FULL`; a cache rarely needs more. */
    readonly synchronous?: 'OFF' | 'NORMAL' | 'FULL';
    /** Extra PRAGMAs applied last (names `[a-z_]+`, values `[A-Za-z0-9_.-]+`). */
    readonly pragmas?: Readonly<Record<string, string | number>>;
    /** What to do when the file is corrupt / not a database. `'recreate'` deletes and rebuilds it (cache data is disposable). */
    readonly onCorruption?: 'throw' | 'recreate';
    /** `health()` reports `degraded` above this probe latency. Default 50 ms. */
    readonly degradedLatencyMs?: number;
    readonly onWarning?: (message: string, error?: unknown) => void;
}
/**
 * SQLite backend: a durable, zero-infrastructure complement to the memory adapter (and a fallback
 * L2 when Redis is unavailable). Uses Node's built-in `node:sqlite` unless another engine is supplied.
 *
 * ### Performance design
 * - **WAL + `synchronous=NORMAL`**, memory-mapped reads, large page cache, `temp_store=MEMORY`.
 * - **Prepared statements** are created once; dynamic IN-lists are padded to power-of-two buckets so a
 *   handful of statements serve every batch size.
 * - **One statement per write** (UPSERT with the condition in its `WHERE`); explicit transactions are used
 *   only when tags are involved, and batch writes share one transaction per chunk.
 * - **Cheap expiry**: reads filter on an indexed `expires_at`; a background loop purges in small batches
 *   and reclaims space with incremental vacuum. Optional `maxBytes` cap evicts soonest-to-expire first.
 * - **Event-loop friendliness**: SQLite here is synchronous, so every operation is short and bounded;
 *   chunked operations (`setMany`, scans, prefix/tag deletes, purges) yield to the loop between chunks.
 * - **Range scans** use the primary-key index (`k >= prefix AND k < prefix+U+10FFFF`), keyset-paginated so
 *   no statement stays open across awaits.
 *
 * ### Semantics
 * - CAS tokens are unique per write (process-random prefix + counter): ABA-safe, shared across processes.
 * - Multi-process safe on one host (WAL + busy timeout + `BEGIN IMMEDIATE`). `scope` is `'host'` for files
 *   and `'isolate'` for `:memory:`. There is no cross-process notification, so pair with the invalidation
 *   bus (or short L1 TTLs) if several processes use L1 over one file.
 * - Tag rows for an entry are removed by a trigger when the entry is deleted/purged. If another process
 *   adds the first-ever tags after this one started, replacing a tagged key here may leave an orphan tag
 *   row; that only causes a harmless extra delete on later tag invalidation.
 * - Not supported (by design): pub/sub, distributed locks, in-process eviction policies.
 *
 * @example
 * ```ts
 * new SQLiteAdapter({ path: './.cache/app.sqlite', maxBytes: 512 * 1024 * 1024 });
 *
 * // another engine (better-sqlite3):
 * import Database from 'better-sqlite3';
 * new SQLiteAdapter({ path: './app.sqlite', driver: { name: 'better-sqlite3', open: (p) => new Database(p) } });
 * ```
 */
export declare class SQLiteAdapter implements IAtomicAdapter, ITaggableAdapter, IScannableAdapter {
    readonly id: string;
    readonly kind = "sqlite";
    readonly capabilities: AdapterCapabilities;
    private readonly path;
    private readonly fileBacked;
    private readonly driver;
    private readonly o;
    private readonly maxValueBytes;
    private readonly maxBytes?;
    private readonly extraPragmas;
    private readonly warn;
    private readonly t;
    private db;
    private s;
    private started;
    private stopped;
    private tagsInUse;
    private txDepth;
    private seq;
    private readonly tokenPrefix;
    private readonly dynamic;
    private timer?;
    private maintaining?;
    /** `new SQLiteAdapter(options)`; the legacy `new SQLiteAdapter(id, path)` form is also accepted. */
    constructor(options?: SQLiteAdapterOptions | string, legacyPath?: string);
    /** Idempotent. Opens the database, applies PRAGMAs, migrates the schema, prepares statements, starts maintenance. */
    start(ctx: OperationContext): Promise<void>;
    /** Idempotent. Stops maintenance, optimizes, checkpoints the WAL and closes the database. */
    stop(_ctx: OperationContext): Promise<void>;
    /** Probe latency; `degraded` when slow. Never throws. */
    health(_ctx: OperationContext): Promise<AdapterHealth>;
    /**
     * Purges expired rows (in small batches), enforces `maxBytes`, and reclaims space. Runs automatically
     * every `purgeIntervalMs`; callable on demand (tests, admin endpoints). Concurrent calls share one run.
     */
    runMaintenance(): Promise<{
        purged: number;
        evicted: number;
    }>;
    get(key: CacheKey, ctx: OperationContext): Promise<EncodedEntry | undefined>;
    getMany(keys: readonly CacheKey[], ctx: OperationContext): Promise<ReadonlyMap<CacheKey, EncodedEntry>>;
    set(key: CacheKey, entry: EncodedEntry, options: AdapterWriteOptions, ctx: OperationContext): Promise<WriteOutcome>;
    /** One transaction per chunk (fewer fsync-equivalents, atomic per chunk); yields between chunks. */
    setMany(entries: ReadonlyMap<CacheKey, EncodedEntry>, options: AdapterWriteOptions, ctx: OperationContext): Promise<BatchWriteOutcome>;
    delete(key: CacheKey, ctx: OperationContext): Promise<boolean>;
    deleteMany(keys: readonly CacheKey[], ctx: OperationContext): Promise<number>;
    has(key: CacheKey, ctx: OperationContext): Promise<boolean>;
    /** Replaces the adapter-level (physical) TTL of a live entry. */
    touch(key: CacheKey, ttlMs: DurationMs, ctx: OperationContext): Promise<boolean>;
    /** Writes only if the stored entry still carries `expected` (`null` ⇒ no live entry may exist). */
    compareAndSet(key: CacheKey, entry: EncodedEntry, expected: CasToken | null, options: AdapterWriteOptions, ctx: OperationContext): Promise<WriteOutcome>;
    /** Atomic counter (own table, `BEGIN IMMEDIATE`, multi-process safe). TTL applies when the counter is created/expired. */
    increment(key: CacheKey, delta: number, ttlMs: DurationMs | undefined, ctx: OperationContext): Promise<number>;
    /** Deletes every entry carrying `tag` whose key starts with `namespacePrefix` (batched, yields between batches). */
    deleteByTag(tag: Tag, namespacePrefix: string, ctx: OperationContext): Promise<number>;
    scan(prefix: string, options: {
        readonly batchSize?: number;
    }, ctx: OperationContext): AsyncIterable<CacheKey>;
    deleteByPrefix(prefix: string, ctx: OperationContext): Promise<number>;
    /** Synchronous core of every write. `cas`: `''` ⇒ must be absent, otherwise the expected token. */
    private writeOne;
    private applyWrite;
    /** Short explicit transaction (`BEGIN IMMEDIATE` avoids lock-upgrade deadlocks). Never spans an await. */
    private tx;
    private toEntry;
    private openAndInit;
    /** Cache data is disposable: an incompatible schema version is dropped and rebuilt. */
    private migrate;
    private prepareAll;
    /** IN-list statements, cached by (kind, bucket size). */
    private inStmt;
    private maintain;
    /** Database size excluding free pages. */
    private usedBytes;
    private guard;
    /** Runs a synchronous DB operation: abort check, started check, error mapping. */
    private run;
    private fail;
    private policy;
    private ttl;
    private k;
}
//# sourceMappingURL=SQLiteAdapter.d.ts.map