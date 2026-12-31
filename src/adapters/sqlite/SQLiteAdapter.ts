import { randomBytes } from 'node:crypto';
import { mkdirSync, rmSync } from 'node:fs';
import { dirname } from 'node:path';
import { CacheError } from './../../core/lib/error';
import { chunk } from './../../core/lib/utils';
import { headerFromWire, headerToWire } from './../../core/lib/utils/entry-wire';
import type {
    AdapterCapabilities,
    AdapterHealth,
    AdapterWriteOptions,
    BatchWriteOutcome,
    CacheKey,
    CasToken,
    DurationMs,
    EncodedEntry,
    IAtomicAdapter,
    IScannableAdapter,
    ITaggableAdapter,
    OperationContext,
    Tag,
    WriteOutcome,
} from './../../types';

// ════════════════════════════════════════════════════════════════════════════
// Driver abstraction (any synchronous SQLite binding with this shape works)
// ════════════════════════════════════════════════════════════════════════════

export type SQLValue = null | number | bigint | string | Uint8Array;

export interface SQLiteStatement {
  run(...params: SQLValue[]): { changes: number | bigint };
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
export const nodeSqliteDriver: SQLiteDriver = {
  name: 'node:sqlite',
  async open(path: string): Promise<SQLiteDatabase> {
    const specifier = 'node:sqlite';
    let mod: { DatabaseSync: new (path: string) => SQLiteDatabase };
    try {
      mod = (await import(/* webpackIgnore: true */ /* turbopackIgnore: true */ specifier)) as typeof mod;
    } catch (cause) {
      throw new CacheError(
        'node:sqlite is unavailable (needs Node ≥ 22.5). Pass `driver` (e.g. better-sqlite3) instead.',
        'ADAPTER_UNAVAILABLE',
        { retryable: false, cause },
      );
    }
    return new mod.DatabaseSync(path);
  },
};

// ════════════════════════════════════════════════════════════════════════════
// Options
// ════════════════════════════════════════════════════════════════════════════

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

// ════════════════════════════════════════════════════════════════════════════
// Helpers
// ════════════════════════════════════════════════════════════════════════════

const SCHEMA_VERSION = 1;
const MAX_KEY_BYTES = 4096;
const FOREVER = Number.MAX_SAFE_INTEGER;
const WRITE_CHUNK = 200;
const IN_CHUNK = 500;
const BUCKETS = [1, 2, 4, 8, 16, 32, 64, 128, 256, 512] as const;
const STMT_CACHE_LIMIT = 64;
/** Upper bound of a key range for a prefix (U+10FFFF is the largest scalar value). */
const UPPER = '\u{10FFFF}';

const tick = (): Promise<void> => new Promise((resolve) => setImmediate(resolve));
const changes = (r: { changes: number | bigint }): number => Number(r.changes);
const toBytes = (v: unknown): Uint8Array => (v instanceof Uint8Array ? v : new Uint8Array(v as ArrayBuffer));
const bucketOf = (n: number): number => BUCKETS.find((b) => b >= n) ?? n;

/** Pads a key list to its bucket size (repeating the last key) so IN-list statements are reused. */
function padded(keys: readonly string[]): string[] {
  const out = [...keys];
  const size = bucketOf(out.length);
  while (out.length < size) out.push(out[out.length - 1]!);
  return out;
}

interface Stmts {
  get: SQLiteStatement;
  has: SQLiteStatement;
  upsert: SQLiteStatement;
  upsertNx: SQLiteStatement;
  upsertNewer: SQLiteStatement;
  updateIf: SQLiteStatement;
  updateCas: SQLiteStatement;
  touch: SQLiteStatement;
  delOne: SQLiteStatement;
  tagDel: SQLiteStatement;
  tagIns: SQLiteStatement;
  tagKeys: SQLiteStatement;
  anyTags: SQLiteStatement;
  scanFirst: SQLiteStatement;
  scanNext: SQLiteStatement;
  prefixDel: SQLiteStatement;
  purge: SQLiteStatement;
  purgeCounters: SQLiteStatement;
  oldest: SQLiteStatement;
  incr: SQLiteStatement;
  incrGet: SQLiteStatement;
  pageCount: SQLiteStatement;
  freePages: SQLiteStatement;
  pageSize: SQLiteStatement;
  ping: SQLiteStatement;
  begin: SQLiteStatement;
  commit: SQLiteStatement;
  rollback: SQLiteStatement;
}

// ════════════════════════════════════════════════════════════════════════════
// Adapter
// ════════════════════════════════════════════════════════════════════════════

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
export class SQLiteAdapter implements IAtomicAdapter, ITaggableAdapter, IScannableAdapter {
  public readonly id: string;
  public readonly kind = 'sqlite';
  public readonly capabilities: AdapterCapabilities;

  private readonly path: string;
  private readonly fileBacked: boolean;
  private readonly driver: SQLiteDriver;
  private readonly o: Required<Pick<SQLiteAdapterOptions, 'purgeIntervalMs' | 'purgeBatchSize' | 'cacheSizeKiB' | 'mmapBytes' | 'busyTimeoutMs' | 'synchronous' | 'onCorruption' | 'degradedLatencyMs'>>;
  private readonly maxValueBytes: number;
  private readonly maxBytes?: number;
  private readonly extraPragmas: Readonly<Record<string, string | number>>;
  private readonly warn: (message: string, error?: unknown) => void;
  private readonly t: { readonly e: string; readonly g: string; readonly c: string; readonly m: string; readonly p: string };

  private db!: SQLiteDatabase;
  private s!: Stmts;
  private started = false;
  private stopped = false;
  private tagsInUse = false;
  private txDepth = 0;
  private seq = 0;
  private readonly tokenPrefix = randomBytes(6).toString('hex');
  private readonly dynamic = new Map<string, SQLiteStatement>();
  private timer?: ReturnType<typeof setInterval>;
  private maintaining?: Promise<{ purged: number; evicted: number }>;

  /** `new SQLiteAdapter(options)`; the legacy `new SQLiteAdapter(id, path)` form is also accepted. */
  constructor(options: SQLiteAdapterOptions | string = {}, legacyPath?: string) {
    const opts: SQLiteAdapterOptions = typeof options === 'string' ? { id: options, ...(legacyPath ? { path: legacyPath } : {}) } : options;
    this.id = opts.id ?? 'sqlite';
    this.path = opts.path ?? ':memory:';
    this.fileBacked = this.path !== ':memory:' && !this.path.startsWith('file::memory:');
    this.driver = opts.driver ?? nodeSqliteDriver;
    this.maxValueBytes = opts.maxValueBytes ?? 32 * 1024 * 1024;
    this.maxBytes = opts.maxBytes;
    this.warn = opts.onWarning ?? (() => {});
    this.extraPragmas = opts.pragmas ?? {};
    this.o = {
      purgeIntervalMs: opts.purgeIntervalMs ?? 60_000,
      purgeBatchSize: Math.max(100, opts.purgeBatchSize ?? 2_000),
      cacheSizeKiB: opts.cacheSizeKiB ?? 65_536,
      mmapBytes: opts.mmapBytes ?? 256 * 1024 * 1024,
      busyTimeoutMs: opts.busyTimeoutMs ?? 5_000,
      synchronous: opts.synchronous ?? 'NORMAL',
      onCorruption: opts.onCorruption ?? 'throw',
      degradedLatencyMs: opts.degradedLatencyMs ?? 50,
    };
    const prefix = opts.tablePrefix ?? 'oc_';
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(prefix)) throw new Error('SQLiteAdapter tablePrefix must match [A-Za-z_][A-Za-z0-9_]*');
    this.t = { e: `${prefix}entries`, g: `${prefix}tags`, c: `${prefix}counters`, m: `${prefix}meta`, p: prefix };

    this.capabilities = {
      maxKeyBytes: MAX_KEY_BYTES,
      maxValueBytes: this.maxValueBytes,
      nativeTtl: true,
      batch: true,
      atomic: true,
      tags: true,
      scan: true,
      pubSub: false,
      locks: false,
      evictable: false,
      durable: this.fileBacked,
      scope: this.fileBacked ? 'host' : 'isolate',
    };
  }

  // ══════════════════════════════════════════════════════════════════════════
  // Lifecycle & health
  // ══════════════════════════════════════════════════════════════════════════

  /** Idempotent. Opens the database, applies PRAGMAs, migrates the schema, prepares statements, starts maintenance. */
  public async start(ctx: OperationContext): Promise<void> {
    if (this.started) return;
    if (this.stopped) throw new CacheError('SQLiteAdapter was stopped and cannot be restarted', 'ADAPTER_UNAVAILABLE', { adapterId: this.id, retryable: false });
    this.guard(ctx);
    try {
      this.db = await this.openAndInit();
    } catch (e) {
      if (this.fileBacked && this.o.onCorruption === 'recreate' && /malformed|corrupt|not a database|NOTADB|CORRUPT/i.test(String(e))) {
        this.warn('database file is corrupt; recreating it', e);
        for (const suffix of ['', '-wal', '-shm']) rmSync(`${this.path}${suffix}`, { force: true });
        this.db = await this.openAndInit();
      } else {
        throw this.fail(e, ctx, 'start');
      }
    }
    this.s = this.prepareAll();
    this.tagsInUse = this.s.anyTags.get() !== undefined;
    this.started = true;
    if (this.o.purgeIntervalMs > 0) {
      this.timer = setInterval(() => void this.runMaintenance().catch((e) => this.warn('maintenance failed', e)), this.o.purgeIntervalMs);
      this.timer.unref?.();
    }
  }

  /** Idempotent. Stops maintenance, optimizes, checkpoints the WAL and closes the database. */
  public async stop(_ctx: OperationContext): Promise<void> {
    if (this.stopped) return;
    this.stopped = true;
    if (this.timer) clearInterval(this.timer);
    if (!this.started) return;
    this.started = false;
    await this.maintaining?.catch(() => undefined);
    try {
      this.db.exec('PRAGMA optimize');
      if (this.fileBacked) this.db.exec('PRAGMA wal_checkpoint(TRUNCATE)');
    } catch (e) {
      this.warn('shutdown optimize/checkpoint failed', e);
    }
    this.db.close();
  }

  /** Probe latency; `degraded` when slow. Never throws. */
  public async health(_ctx: OperationContext): Promise<AdapterHealth> {
    if (!this.started) return { status: 'unavailable', reason: 'not started' };
    const t0 = performance.now();
    try {
      this.s.ping.get();
      const latencyMs = Math.round(performance.now() - t0);
      return latencyMs > this.o.degradedLatencyMs
        ? { status: 'degraded', reason: `slow probe (${latencyMs} ms)`, latencyMs }
        : { status: 'healthy', latencyMs };
    } catch (e) {
      return { status: 'unavailable', reason: e instanceof Error ? e.message : String(e) };
    }
  }

  /**
   * Purges expired rows (in small batches), enforces `maxBytes`, and reclaims space. Runs automatically
   * every `purgeIntervalMs`; callable on demand (tests, admin endpoints). Concurrent calls share one run.
   */
  public runMaintenance(): Promise<{ purged: number; evicted: number }> {
    if (!this.started) return Promise.resolve({ purged: 0, evicted: 0 });
    this.maintaining ??= this.maintain().finally(() => {
      this.maintaining = undefined;
    });
    return this.maintaining;
  }

  // ══════════════════════════════════════════════════════════════════════════
  // ICacheAdapter
  // ══════════════════════════════════════════════════════════════════════════

  public async get(key: CacheKey, ctx: OperationContext): Promise<EncodedEntry | undefined> {
    return this.run('get', ctx, () => {
      const row = this.s.get.get(this.k(key), Date.now());
      return row ? this.toEntry(key, row) : undefined;
    });
  }

  public async getMany(keys: readonly CacheKey[], ctx: OperationContext): Promise<ReadonlyMap<CacheKey, EncodedEntry>> {
    const out = new Map<CacheKey, EncodedEntry>();
    for (const part of chunk([...new Set(keys)], IN_CHUNK)) {
      const rows = this.run('getMany', ctx, () => this.inStmt('get', part.length).all(...padded(part.map((k) => this.k(k))), Date.now()));
      for (const row of rows) {
        const key = String(row.k) as CacheKey;
        const entry = this.toEntry(key, row);
        if (entry) out.set(key, entry);
      }
      if (keys.length > IN_CHUNK) await tick();
    }
    return out;
  }

  public async set(key: CacheKey, entry: EncodedEntry, options: AdapterWriteOptions, ctx: OperationContext): Promise<WriteOutcome> {
    return this.run('set', ctx, () => this.writeOne(key, entry, options));
  }

  /** One transaction per chunk (fewer fsync-equivalents, atomic per chunk); yields between chunks. */
  public async setMany(entries: ReadonlyMap<CacheKey, EncodedEntry>, options: AdapterWriteOptions, ctx: OperationContext): Promise<BatchWriteOutcome> {
    const results = new Map<CacheKey, WriteOutcome | CacheError>();
    const parts = chunk([...entries], WRITE_CHUNK);
    for (const part of parts) {
      this.run('setMany', ctx, () =>
        this.tx(() => {
          for (const [key, entry] of part) {
            try {
              results.set(key, this.writeOne(key, entry, options));
            } catch (e) {
              results.set(key, this.fail(e, ctx, 'setMany'));
            }
          }
        }),
      );
      if (parts.length > 1) await tick();
    }
    return { results };
  }

  public async delete(key: CacheKey, ctx: OperationContext): Promise<boolean> {
    return this.run('delete', ctx, () => changes(this.s.delOne.run(this.k(key), Date.now())) > 0);
  }

  public async deleteMany(keys: readonly CacheKey[], ctx: OperationContext): Promise<number> {
    let removed = 0;
    const parts = chunk([...new Set(keys)], IN_CHUNK);
    for (const part of parts) {
      removed += this.run('deleteMany', ctx, () => changes(this.inStmt('del', part.length).run(...padded(part.map((k) => this.k(k))), Date.now())));
      if (parts.length > 1) await tick();
    }
    return removed;
  }

  public async has(key: CacheKey, ctx: OperationContext): Promise<boolean> {
    return this.run('has', ctx, () => this.s.has.get(this.k(key), Date.now()) !== undefined);
  }

  /** Replaces the adapter-level (physical) TTL of a live entry. */
  public async touch(key: CacheKey, ttlMs: DurationMs, ctx: OperationContext): Promise<boolean> {
    const ttl = this.ttl(ttlMs);
    return this.run('touch', ctx, () => {
      const now = Date.now();
      return changes(this.s.touch.run(now + ttl, this.k(key), now)) > 0;
    });
  }

  // ══════════════════════════════════════════════════════════════════════════
  // IAtomicAdapter
  // ══════════════════════════════════════════════════════════════════════════

  /** Writes only if the stored entry still carries `expected` (`null` ⇒ no live entry may exist). */
  public async compareAndSet(key: CacheKey, entry: EncodedEntry, expected: CasToken | null, options: AdapterWriteOptions, ctx: OperationContext): Promise<WriteOutcome> {
    return this.run('compareAndSet', ctx, () => this.writeOne(key, entry, options, expected ?? ''));
  }

  /** Atomic counter (own table, `BEGIN IMMEDIATE`, multi-process safe). TTL applies when the counter is created/expired. */
  public async increment(key: CacheKey, delta: number, ttlMs: DurationMs | undefined, ctx: OperationContext): Promise<number> {
    if (!Number.isInteger(delta)) throw this.policy('increment delta must be an integer');
    const ttl = ttlMs === undefined ? undefined : this.ttl(ttlMs);
    return this.run('increment', ctx, () =>
      this.tx(() => {
        const now = Date.now();
        this.s.incr.run(this.k(key), delta, ttl === undefined ? FOREVER : now + ttl, now, now);
        return Number(this.s.incrGet.get(this.k(key))?.v ?? 0);
      }),
    );
  }

  // ══════════════════════════════════════════════════════════════════════════
  // ITaggableAdapter / IScannableAdapter
  // ══════════════════════════════════════════════════════════════════════════

  /** Deletes every entry carrying `tag` whose key starts with `namespacePrefix` (batched, yields between batches). */
  public async deleteByTag(tag: Tag, namespacePrefix: string, ctx: OperationContext): Promise<number> {
    let total = 0;
    for (;;) {
      const keys = this.run('deleteByTag', ctx, () =>
        this.s.tagKeys.all(tag, namespacePrefix, namespacePrefix + UPPER, IN_CHUNK).map((r) => String(r.k)),
      );
      if (keys.length === 0) return total;
      total += this.run('deleteByTag', ctx, () =>
        this.tx(() => {
          const args = padded(keys);
          const removed = changes(this.inStmt('delAll', keys.length).run(...args));
          this.inStmt('tagDelIn', keys.length).run(tag, ...args); // also clears orphan tag rows (no entry ⇒ no trigger)
          return removed;
        }),
      );
      if (keys.length < IN_CHUNK) return total;
      await tick();
    }
  }

  public async *scan(prefix: string, options: { readonly batchSize?: number }, ctx: OperationContext): AsyncIterable<CacheKey> {
    const limit = Math.min(1_000, Math.max(10, options.batchSize ?? 200));
    const upper = prefix + UPPER;
    let last: string | undefined;
    for (;;) {
      const rows = this.run('scan', ctx, () =>
        last === undefined
          ? this.s.scanFirst.all(prefix, upper, Date.now(), limit)
          : this.s.scanNext.all(last, upper, Date.now(), limit),
      );
      for (const r of rows) yield String(r.k) as CacheKey;
      if (rows.length < limit) return;
      last = String(rows[rows.length - 1]!.k);
      await tick(); // no statement is held open across the yield
    }
  }

  public async deleteByPrefix(prefix: string, ctx: OperationContext): Promise<number> {
    let total = 0;
    for (;;) {
      const n = this.run('deleteByPrefix', ctx, () => changes(this.s.prefixDel.run(prefix, prefix + UPPER, IN_CHUNK)));
      total += n;
      if (n < IN_CHUNK) return total;
      await tick();
    }
  }

  // ══════════════════════════════════════════════════════════════════════════
  // Internals
  // ══════════════════════════════════════════════════════════════════════════

  /** Synchronous core of every write. `cas`: `''` ⇒ must be absent, otherwise the expected token. */
  private writeOne(key: CacheKey, entry: EncodedEntry, o: AdapterWriteOptions, cas?: string): WriteOutcome {
    if (entry.payload.byteLength > this.maxValueBytes) return { stored: false, reason: 'too-large' };
    const now = Date.now();
    const k = this.k(key);
    const expiresAt = now + this.ttl(o.ttlMs);
    const generation = Number.isFinite(entry.header.generation) ? entry.header.generation : 0;
    const token = `${this.tokenPrefix}${(this.seq++).toString(36)}`;
    const header = JSON.stringify(headerToWire(entry.header));
    const tags = entry.header.tags;
    const row: SQLValue[] = [k, expiresAt, generation, token, header, entry.payload];

    const apply = (): boolean => {
      const stored = this.applyWrite(row, k, now, o, cas);
      if (stored && (this.tagsInUse || tags.length > 0)) {
        this.s.tagDel.run(k);
        for (const t of tags) this.s.tagIns.run(t, k);
      }
      return stored;
    };
    if (tags.length > 0) this.tagsInUse = true;
    // A single UPSERT is atomic by itself; wrap in a transaction only when the tag index is touched.
    const stored = this.tagsInUse ? this.tx(apply) : apply();
    return stored ? { stored: true, casToken: token as CasToken } : { stored: false, reason: 'condition-failed' };
  }

  private applyWrite(row: SQLValue[], k: string, now: number, o: AdapterWriteOptions, cas?: string): boolean {
    const [, expiresAt, generation, token, header, payload] = row as [string, number, number, string, string, Uint8Array];
    const update = (extra: SQLValue[]): boolean => changes(this.s.updateIf.run(expiresAt, generation, token, header, payload, ...extra)) > 0;
    if (cas !== undefined) {
      return cas === ''
        ? changes(this.s.upsertNx.run(...row, now)) > 0
        : changes(this.s.updateCas.run(expiresAt, generation, token, header, payload, k, cas, now)) > 0;
    }
    const c = o.condition;
    if (!c) return changes(this.s.upsert.run(...row)) > 0;
    switch (c.kind) {
      case 'if-absent':
        return changes(this.s.upsertNx.run(...row, now)) > 0;
      case 'if-present':
        return update([k, now]);
      case 'if-cas':
        return changes(this.s.updateCas.run(expiresAt, generation, token, header, payload, k, c.token, now)) > 0;
      case 'if-newer':
        return changes(this.s.upsertNewer.run(...row, now, c.generation)) > 0;
    }
  }

  /** Short explicit transaction (`BEGIN IMMEDIATE` avoids lock-upgrade deadlocks). Never spans an await. */
  private tx<R>(fn: () => R): R {
    if (this.txDepth > 0) return fn();
    this.s.begin.run();
    this.txDepth = 1;
    try {
      const result = fn();
      this.s.commit.run();
      return result;
    } catch (e) {
      try {
        this.s.rollback.run();
      } catch {
        /* connection already rolled back */
      }
      throw e;
    } finally {
      this.txDepth = 0;
    }
  }

  private toEntry(key: CacheKey, row: Record<string, unknown>): EncodedEntry | undefined {
    try {
      return {
        header: headerFromWire(JSON.parse(String(row.header)) as Record<string, unknown>),
        payload: toBytes(row.payload),
        casToken: String(row.token) as CasToken,
      };
    } catch (e) {
      this.warn('discarding unreadable cache row', e);
      try {
        this.s.delOne.run(this.k(key), 0); // expires_at > 0 is always true → removes the bad row
      } catch {
        /* best effort */
      }
      return undefined;
    }
  }

  private async openAndInit(): Promise<SQLiteDatabase> {
    if (this.fileBacked && !this.path.startsWith('file:')) mkdirSync(dirname(this.path), { recursive: true });
    const db = await this.driver.open(this.path);
    try {
      const pragmas: string[] = [
        `PRAGMA busy_timeout = ${this.o.busyTimeoutMs}`,
        // Only effective on a brand-new file, so they must precede table creation:
        'PRAGMA page_size = 8192',
        'PRAGMA auto_vacuum = INCREMENTAL',
        ...(this.fileBacked ? ['PRAGMA journal_mode = WAL', 'PRAGMA wal_autocheckpoint = 2000', 'PRAGMA journal_size_limit = 67108864'] : []),
        `PRAGMA synchronous = ${this.o.synchronous}`,
        'PRAGMA temp_store = MEMORY',
        `PRAGMA cache_size = -${this.o.cacheSizeKiB}`,
        ...(this.fileBacked && this.o.mmapBytes > 0 ? [`PRAGMA mmap_size = ${this.o.mmapBytes}`] : []),
        'PRAGMA foreign_keys = OFF',
      ];
      for (const [name, value] of Object.entries(this.extraPragmas)) {
        if (!/^[a-z_]+$/.test(name) || !/^[A-Za-z0-9_.-]+$/.test(String(value))) throw new Error(`unsafe pragma: ${name}`);
        pragmas.push(`PRAGMA ${name} = ${value}`);
      }
      for (const p of pragmas) db.exec(p);
      this.migrate(db);
      return db;
    } catch (e) {
      try {
        db.close();
      } catch {
        /* ignore */
      }
      throw e;
    }
  }

  /** Cache data is disposable: an incompatible schema version is dropped and rebuilt. */
  private migrate(db: SQLiteDatabase): void {
    const { e, g, c, m } = this.t;
    db.exec(`CREATE TABLE IF NOT EXISTS ${m} (key TEXT PRIMARY KEY, value TEXT NOT NULL) WITHOUT ROWID`);
    const row = db.prepare(`SELECT value FROM ${m} WHERE key = 'schema_version'`).get();
    if (row && Number(row.value) !== SCHEMA_VERSION) {
      db.exec(`DROP TRIGGER IF EXISTS ${this.t.p}entries_ad; DROP TABLE IF EXISTS ${e}; DROP TABLE IF EXISTS ${g}; DROP TABLE IF EXISTS ${c};`);
    }
    db.exec(`
      CREATE TABLE IF NOT EXISTS ${e} (
        k          TEXT PRIMARY KEY,
        expires_at INTEGER NOT NULL,
        generation REAL    NOT NULL,
        token      TEXT    NOT NULL,
        header     TEXT    NOT NULL,
        payload    BLOB    NOT NULL
      );
      CREATE INDEX IF NOT EXISTS ${this.t.p}entries_exp ON ${e}(expires_at);
      CREATE TABLE IF NOT EXISTS ${g} (tag TEXT NOT NULL, k TEXT NOT NULL, PRIMARY KEY (tag, k)) WITHOUT ROWID;
      CREATE INDEX IF NOT EXISTS ${this.t.p}tags_k ON ${g}(k);
      CREATE TABLE IF NOT EXISTS ${c} (k TEXT PRIMARY KEY, v INTEGER NOT NULL, expires_at INTEGER NOT NULL) WITHOUT ROWID;
      CREATE TRIGGER IF NOT EXISTS ${this.t.p}entries_ad AFTER DELETE ON ${e}
        BEGIN DELETE FROM ${g} WHERE k = OLD.k; END;
      INSERT OR REPLACE INTO ${m} (key, value) VALUES ('schema_version', '${SCHEMA_VERSION}');
    `);
  }

  private prepareAll(): Stmts {
    const { e, g, c } = this.t;
    const p = (sql: string): SQLiteStatement => this.db.prepare(sql);
    const insert = `INSERT INTO ${e} (k, expires_at, generation, token, header, payload) VALUES (?, ?, ?, ?, ?, ?)
      ON CONFLICT(k) DO UPDATE SET expires_at = excluded.expires_at, generation = excluded.generation,
        token = excluded.token, header = excluded.header, payload = excluded.payload`;
    const set = `SET expires_at = ?, generation = ?, token = ?, header = ?, payload = ?`;
    return {
      get: p(`SELECT header, payload, token FROM ${e} WHERE k = ? AND expires_at > ?`),
      has: p(`SELECT 1 AS x FROM ${e} WHERE k = ? AND expires_at > ?`),
      upsert: p(insert),
      upsertNx: p(`${insert} WHERE ${e}.expires_at <= ?`),
      upsertNewer: p(`${insert} WHERE ${e}.expires_at <= ? OR ${e}.generation < ?`),
      updateIf: p(`UPDATE ${e} ${set} WHERE k = ? AND expires_at > ?`),
      updateCas: p(`UPDATE ${e} ${set} WHERE k = ? AND token = ? AND expires_at > ?`),
      touch: p(`UPDATE ${e} SET expires_at = ? WHERE k = ? AND expires_at > ?`),
      delOne: p(`DELETE FROM ${e} WHERE k = ? AND expires_at > ?`),
      tagDel: p(`DELETE FROM ${g} WHERE k = ?`),
      tagIns: p(`INSERT OR IGNORE INTO ${g} (tag, k) VALUES (?, ?)`),
      tagKeys: p(`SELECT k FROM ${g} WHERE tag = ? AND k >= ? AND k < ? LIMIT ?`),
      anyTags: p(`SELECT 1 AS x FROM ${g} LIMIT 1`),
      scanFirst: p(`SELECT k FROM ${e} WHERE k >= ? AND k < ? AND expires_at > ? ORDER BY k LIMIT ?`),
      scanNext: p(`SELECT k FROM ${e} WHERE k > ? AND k < ? AND expires_at > ? ORDER BY k LIMIT ?`),
      prefixDel: p(`DELETE FROM ${e} WHERE rowid IN (SELECT rowid FROM ${e} WHERE k >= ? AND k < ? LIMIT ?)`),
      purge: p(`DELETE FROM ${e} WHERE rowid IN (SELECT rowid FROM ${e} WHERE expires_at <= ? LIMIT ?)`),
      purgeCounters: p(`DELETE FROM ${c} WHERE expires_at <= ?`),
      oldest: p(`DELETE FROM ${e} WHERE rowid IN (SELECT rowid FROM ${e} ORDER BY expires_at LIMIT ?)`),
      incr: p(
        `INSERT INTO ${c} (k, v, expires_at) VALUES (?, ?, ?) ON CONFLICT(k) DO UPDATE SET
           v = CASE WHEN ${c}.expires_at <= ? THEN excluded.v ELSE ${c}.v + excluded.v END,
           expires_at = CASE WHEN ${c}.expires_at <= ? THEN excluded.expires_at ELSE ${c}.expires_at END`,
      ),
      incrGet: p(`SELECT v FROM ${c} WHERE k = ?`),
      pageCount: p('PRAGMA page_count'),
      freePages: p('PRAGMA freelist_count'),
      pageSize: p('PRAGMA page_size'),
      ping: p('SELECT 1 AS x'),
      begin: p('BEGIN IMMEDIATE'),
      commit: p('COMMIT'),
      rollback: p('ROLLBACK'),
    };
  }

  /** IN-list statements, cached by (kind, bucket size). */
  private inStmt(kind: 'get' | 'del' | 'delAll' | 'tagDelIn', n: number): SQLiteStatement {
    const size = bucketOf(n);
    const id = `${kind}:${size}`;
    let stmt = this.dynamic.get(id);
    if (stmt) return stmt;
    const { e, g } = this.t;
    const ph = Array.from({ length: size }, () => '?').join(',');
    const sql = {
      get: `SELECT k, header, payload, token FROM ${e} WHERE k IN (${ph}) AND expires_at > ?`,
      del: `DELETE FROM ${e} WHERE k IN (${ph}) AND expires_at > ?`,
      delAll: `DELETE FROM ${e} WHERE k IN (${ph})`,
      tagDelIn: `DELETE FROM ${g} WHERE tag = ? AND k IN (${ph})`,
    }[kind];
    stmt = this.db.prepare(sql);
    if (this.dynamic.size >= STMT_CACHE_LIMIT) this.dynamic.delete(this.dynamic.keys().next().value as string);
    this.dynamic.set(id, stmt);
    return stmt;
  }

  private async maintain(): Promise<{ purged: number; evicted: number }> {
    let purged = 0;
    let evicted = 0;
    while (this.started) {
      const n = changes(this.s.purge.run(Date.now(), this.o.purgeBatchSize));
      purged += n;
      if (n < this.o.purgeBatchSize) break;
      await tick();
    }
    if (!this.started) return { purged, evicted };
    this.s.purgeCounters.run(Date.now());

    if (this.maxBytes !== undefined) {
      for (let i = 0; i < 20 && this.started && this.usedBytes() > this.maxBytes; i++) {
        const n = changes(this.s.oldest.run(500));
        evicted += n;
        if (n === 0) break;
        await tick();
      }
    }
    if (this.started && this.fileBacked && purged + evicted > 0) this.db.exec('PRAGMA incremental_vacuum(1000)');
    return { purged, evicted };
  }

  /** Database size excluding free pages. */
  private usedBytes(): number {
    const pages = Number(this.s.pageCount.get()?.page_count ?? 0) - Number(this.s.freePages.get()?.freelist_count ?? 0);
    return pages * Number(this.s.pageSize.get()?.page_size ?? 4096);
  }

  // ── plumbing ──────────────────────────────────────────────────────────────

  private guard(ctx: OperationContext): void {
    if (!ctx.signal.aborted) return;
    const deadline = ctx.deadline !== undefined && Date.now() >= ctx.deadline;
    throw new CacheError(deadline ? 'Deadline exceeded' : 'Operation aborted', deadline ? 'DEADLINE_EXCEEDED' : 'ABORTED', { adapterId: this.id, retryable: false });
  }

  /** Runs a synchronous DB operation: abort check, started check, error mapping. */
  private run<R>(op: string, ctx: OperationContext, fn: () => R): R {
    this.guard(ctx);
    if (!this.started) throw new CacheError('SQLiteAdapter is not started', 'ADAPTER_UNAVAILABLE', { adapterId: this.id, retryable: false });
    try {
      return fn();
    } catch (e) {
      throw this.fail(e, ctx, op);
    }
  }

  private fail(e: unknown, ctx: OperationContext, op: string): CacheError {
    if (e instanceof CacheError) return e;
    const message = e instanceof Error ? e.message : String(e);
    const busy = /database is locked|SQLITE_BUSY|SQLITE_LOCKED/i.test(message);
    const fatal = /malformed|corrupt|not a database|disk is full|SQLITE_FULL|readonly database|SQLITE_READONLY|SQLITE_IOERR|disk I\/O/i.test(message);
    return new CacheError(`SQLite ${op} failed: ${message}`, busy ? 'ADAPTER_TIMEOUT' : 'ADAPTER_UNAVAILABLE', {
      adapterId: this.id,
      cause: e,
      ...(fatal ? { retryable: false } : {}),
    });
  }

  private policy(message: string): CacheError {
    return new CacheError(message, 'POLICY_VIOLATION', { adapterId: this.id, retryable: false });
  }

  private ttl(ms: DurationMs): number {
    if (!Number.isFinite(ms) || ms <= 0) throw this.policy('ttlMs must be a positive finite number');
    return Math.max(1, Math.floor(ms));
  }

  private k(key: CacheKey): string {
    if (Buffer.byteLength(key) > MAX_KEY_BYTES) throw this.policy(`key exceeds ${MAX_KEY_BYTES} bytes`);
    return key;
  }
}
