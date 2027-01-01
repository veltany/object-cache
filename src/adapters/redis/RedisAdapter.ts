
/** @module @veltany/object-cache/redis */

import type { ClusterNode, ClusterOptions, RedisOptions } from 'ioredis';
import { Cluster, Redis } from 'ioredis';
import { createHash, randomUUID } from 'node:crypto';
import { CacheError } from './../../core/lib/error';
import { chunk, sleep } from './../../core/lib/utils';
import { headerFromWire, headerToWire } from './../../core/lib/utils/entry-wire';
import type {
    AdapterCapabilities,
    AdapterHealth,
    AdapterWriteOptions,
    BatchWriteOutcome,
    Bytes,
    CacheErrorCode,
    CacheKey,
    CasToken,
    DurationMs,
    EncodedEntry,
    IAtomicAdapter,
    IFencedLease,
    ILockAdapter,
    IPubSubAdapter,
    IScannableAdapter,
    ITaggableAdapter,
    LockOptions,
    OperationContext,
    Tag,
    Unsubscribe,
    WriteOutcome,
} from './../../types';

// ════════════════════════════════════════════════════════════════════════════
// Options
// ════════════════════════════════════════════════════════════════════════════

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
  readonly cluster?: { readonly nodes: ClusterNode[]; readonly options?: ClusterOptions };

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

// ════════════════════════════════════════════════════════════════════════════
// Wire format
// ════════════════════════════════════════════════════════════════════════════

/**
 * One Redis string per entry, so GET/SET/PX-TTL are single atomic commands:
 *
 * ```text
 *  offset  size  field
 *  0       2     magic 'OC'
 *  2       1     frame version (1)
 *  3       8     header.generation (float64 BE)  ← readable from Lua (if-newer writes)
 *  11      4     header JSON length (uint32 BE)
 *  15      n     header JSON (utf-8; integrity digest as base64)
 *  15+n    …     payload (opaque bytes, never interpreted)
 * ```
 */
const MAGIC_0 = 0x4f;
const MAGIC_1 = 0x43;
const FRAME_VERSION = 1;
const FIXED_BYTES = 15;

function encodeFrame(entry: EncodedEntry): Buffer {
  const header = Buffer.from(JSON.stringify(headerToWire(entry.header)), 'utf8');
  const out = Buffer.allocUnsafe(FIXED_BYTES + header.length + entry.payload.byteLength);
  out[0] = MAGIC_0;
  out[1] = MAGIC_1;
  out[2] = FRAME_VERSION;
  out.writeDoubleBE(Number.isFinite(entry.header.generation) ? entry.header.generation : 0, 3);
  out.writeUInt32BE(header.length, 11);
  header.copy(out, FIXED_BYTES);
  out.set(entry.payload, FIXED_BYTES + header.length);
  return out;
}

/** @throws Error when the frame is not a valid entry written by this adapter. */
function decodeFrame(buf: Buffer, casToken: CasToken | undefined): EncodedEntry {
  if (buf.length < FIXED_BYTES || buf[0] !== MAGIC_0 || buf[1] !== MAGIC_1 || buf[2] !== FRAME_VERSION) {
    throw new Error('bad frame magic/version');
  }
  const headerLength = buf.readUInt32BE(11);
  if (FIXED_BYTES + headerLength > buf.length) throw new Error('truncated frame');
  const header = headerFromWire(JSON.parse(buf.toString('utf8', FIXED_BYTES, FIXED_BYTES + headerLength)) );
  return {
    header,
    payload: new Uint8Array(buf.subarray(FIXED_BYTES + headerLength)), // fresh copy: callers never alias Redis buffers
    ...(casToken ? { casToken } : {}),
  };
}

const tokenOf = (frame: Buffer): CasToken => createHash('sha1').update(frame).digest('hex') as CasToken;

// ════════════════════════════════════════════════════════════════════════════
// Lua scripts (each touches ONE key, except lock acquire whose two keys share a hash tag)
// ════════════════════════════════════════════════════════════════════════════

const LUA = {
  /** Compare-and-set. ARGV: expectedSha1 ('' = must be absent), ttlMs, frame. Token == SHA-1 of the stored frame. */
  ocCas: `
    local cur = redis.call('GET', KEYS[1])
    if ARGV[1] == '' then
      if cur then return 0 end
    else
      if (not cur) or redis.sha1hex(cur) ~= ARGV[1] then return 0 end
    end
    redis.call('SET', KEYS[1], ARGV[3], 'PX', ARGV[2])
    return 1`,
  /** Write only if the stored generation (frame bytes 4..11) is lower. ARGV: generation, ttlMs, frame. */
  ocSetNewer: `
    local cur = redis.call('GET', KEYS[1])
    if cur and #cur >= 11 then
      local stored = struct.unpack('>d', string.sub(cur, 4, 11))
      if stored >= tonumber(ARGV[1]) then return 0 end
    end
    redis.call('SET', KEYS[1], ARGV[3], 'PX', ARGV[2])
    return 1`,
  /** Adds a member to a tag index and EXTENDS (never shortens) its TTL. ARGV: member, ttlMs. */
  ocTagAdd: `
    local cur = redis.call('PTTL', KEYS[1])
    redis.call('SADD', KEYS[1], ARGV[1])
    local ttl = tonumber(ARGV[2])
    if cur < 0 or cur < ttl then redis.call('PEXPIRE', KEYS[1], ttl) end
    return 1`,
  /** Atomic counter; sets a TTL only if none exists. ARGV: delta, ttlMs (0 = none). */
  ocIncr: `
    local v = redis.call('INCRBY', KEYS[1], ARGV[1])
    local ttl = tonumber(ARGV[2])
    if ttl > 0 and redis.call('PTTL', KEYS[1]) < 0 then redis.call('PEXPIRE', KEYS[1], ttl) end
    return v`,
  /** Lock + monotonically increasing fencing token (returns 0 when held). KEYS: lock, fence. ARGV: owner, ttlMs, fenceTtlMs. */
  ocLockAcq: `
    if redis.call('SET', KEYS[1], ARGV[1], 'NX', 'PX', ARGV[2]) then
      local token = redis.call('INCR', KEYS[2])
      redis.call('PEXPIRE', KEYS[2], ARGV[3])
      return token
    end
    return 0`,
  ocLockRel: `
    if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end
    return 0`,
  ocLockRenew: `
    if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('PEXPIRE', KEYS[1], ARGV[2]) end
    return 0`,
} as const;

/** Commands registered through `defineCommand` (ioredis uses EVALSHA and transparently falls back to EVAL). */
interface Scripts {
  ocCas(key: string, expected: string, ttlMs: number, frame: Buffer): Promise<number>;
  ocSetNewer(key: string, generation: number, ttlMs: number, frame: Buffer): Promise<number>;
  ocTagAdd(indexKey: string, member: string, ttlMs: number): Promise<number>;
  ocIncr(key: string, delta: number, ttlMs: number): Promise<number>;
  ocLockAcq(lockKey: string, fenceKey: string, owner: string, ttlMs: number, fenceTtlMs: number): Promise<number>;
  ocLockRel(lockKey: string, owner: string): Promise<number>;
  ocLockRenew(lockKey: string, owner: string, ttlMs: number): Promise<number>;
}

// Redis and Cluster expose the same command API; unify them to avoid union-call typing problems.
type Client = Redis & Scripts;

const SCRIPT_KEYS: Record<keyof typeof LUA, number> = {
  ocCas: 1, ocSetNewer: 1, ocTagAdd: 1, ocIncr: 1, ocLockAcq: 2, ocLockRel: 1, ocLockRenew: 1,
};

// ════════════════════════════════════════════════════════════════════════════
// Helpers
// ════════════════════════════════════════════════════════════════════════════

const MAX_KEY_BYTES = 4096;
const MULTI_KEY_CHUNK = 500;
const CONCURRENT_WRITES = 100;

/** Escapes Redis glob metacharacters so a literal prefix can be used in `SCAN MATCH`. */
const globEscape = (s: string): string => s.replace(/[\\*?[\]^]/g, '\\$&');

/** Rejects when `signal` fires; the underlying command keeps running but the caller is released. */
function abortable<R>(signal: AbortSignal, p: Promise<R>): Promise<R> {
  return new Promise<R>((resolve, reject) => {
    const onAbort = (): void => reject(signal.reason ?? new Error('aborted'));
    signal.addEventListener('abort', onAbort, { once: true });
    p.then(
      (v) => { signal.removeEventListener('abort', onAbort); resolve(v); },
      (e) => { signal.removeEventListener('abort', onAbort); reject(e); },
    );
  });
}

/**
 * Fenced, optionally auto-renewing lease. Loss (renewal rejected, or expiry while renewals keep
 * failing) fires {@link RedisLease.lost}; holders must stop work and not write.
 */
class RedisLease implements IFencedLease {
  public readonly lost: AbortSignal;
  private readonly abort = new AbortController();
  private expires: number;
  private done = false;
  private timer?: ReturnType<typeof setInterval>;

  constructor(
    public readonly resource: string,
    public readonly fencingToken: bigint,
    private readonly ttlMs: number,
    autoRenew: boolean,
    private readonly ops: { renew(ttlMs: number): Promise<boolean>; release(): Promise<void>; onDone(): void },
    private readonly now: () => number,
  ) {
    this.lost = this.abort.signal;
    this.expires = now() + ttlMs;
    if (autoRenew) {
      this.timer = setInterval(() => void this.heartbeat(), Math.max(50, Math.floor(ttlMs / 3)));
      this.timer.unref?.();
    }
  }

  public get expiresAt(): number {
    return this.expires;
  }

  public async renew(ttlMs: number): Promise<boolean> {
    if (this.done) return false;
    const ok = await this.ops.renew(ttlMs);
    if (ok) this.expires = this.now() + ttlMs;
    else this.lose();
    return ok;
  }

  public release(): void {
    if (this.done) return;
    this.done = true;
    this.stopTimer();
    this.ops.onDone();
    void this.ops.release().catch(() => undefined); // best effort; the TTL is the safety net
  }

  private async heartbeat(): Promise<void> {
    if (this.done) return;
    try {
      if (await this.ops.renew(this.ttlMs)) this.expires = this.now() + this.ttlMs;
      else this.lose();
    } catch {
      if (this.now() >= this.expires) this.lose(); // transient errors tolerated until the lease would have expired
    }
  }

  private lose(): void {
    if (this.done) return;
    this.done = true;
    this.stopTimer();
    this.ops.onDone();
    this.abort.abort();
  }

  private stopTimer(): void {
    if (this.timer) clearInterval(this.timer);
  }
}

// ════════════════════════════════════════════════════════════════════════════
// Adapter
// ════════════════════════════════════════════════════════════════════════════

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
export class RedisAdapter implements IAtomicAdapter, ITaggableAdapter, IScannableAdapter, IPubSubAdapter, ILockAdapter {
  public readonly id: string;
  public readonly kind = 'redis';
  public readonly capabilities: AdapterCapabilities;

  private readonly c: Client;
  private readonly owned: boolean;
  private readonly isCluster: boolean;
  private readonly prefix: string;
  private readonly maxValueBytes: number;
  private readonly degradedLatencyMs: number;
  private readonly fenceTtlMs: number;
  private readonly withTokens: boolean;
  private readonly warn: (message: string, error?: unknown) => void;
  private readonly now = (): number => Date.now();

  private started = false;
  private stopped = false;
  private sub?: Redis;
  private readonly handlers = new Map<string, Set<(message: Bytes) => void>>();
  private readonly leases = new Set<RedisLease>();

  constructor(options: RedisAdapterOptions = {}) {
    this.id = options.id ?? 'redis';
    this.prefix = options.keyPrefix ?? 'oc:';
    if (/[{}]/.test(this.prefix)) throw new Error('RedisAdapter keyPrefix must not contain "{" or "}"');
    const sources = [options.client, options.url, options.cluster].filter((x) => x !== undefined).length;
    if (sources > 1) throw new Error('RedisAdapter: provide only one of client | url | cluster');

    this.maxValueBytes = options.maxValueBytes ?? 16 * 1024 * 1024;
    this.degradedLatencyMs = options.degradedLatencyMs ?? 250;
    this.fenceTtlMs = options.fenceTtlMs ?? 24 * 60 * 60 * 1000;
    this.withTokens = options.computeCasTokens ?? true;
    this.warn = options.onWarning ?? (() => {});

    const ownedDefaults: RedisOptions = {
      lazyConnect: true,
      maxRetriesPerRequest: 1,
      connectTimeout: 5_000,
      commandTimeout: 3_000,
      enableAutoPipelining: true,
      retryStrategy: (times) => Math.min(times * 100, 3_000),
    };
    let raw: Redis | Cluster;
    if (options.client) {
      raw = options.client;
      this.owned = false;
    } else if (options.cluster) {
      raw = new Cluster(options.cluster.nodes, {
        lazyConnect: true,
        enableAutoPipelining: true,
        ...options.cluster.options,
        redisOptions: { ...ownedDefaults, ...options.cluster.options?.redisOptions },
      });
      this.owned = true;
    } else {
      const merged = { ...ownedDefaults, ...options.redis };
      raw = options.url ? new Redis(options.url, merged) : new Redis(merged);
      this.owned = true;
    }
    this.isCluster = typeof (raw as Cluster).nodes === 'function';
    this.c = raw as unknown as Client;

    if ((this.c.options as { keyPrefix?: string }).keyPrefix) {
      throw new Error("RedisAdapter: do not use ioredis' keyPrefix; use the adapter's keyPrefix option");
    }
    for (const name of Object.keys(LUA) as Array<keyof typeof LUA>) {
      this.c.defineCommand(name, { numberOfKeys: SCRIPT_KEYS[name], lua: LUA[name] });
    }
    if (this.owned) this.c.on('error', (e: Error) => this.warn('redis client error', e));

    this.capabilities = {
      maxKeyBytes: MAX_KEY_BYTES - this.prefix.length - 2,
      maxValueBytes: this.maxValueBytes,
      nativeTtl: true,
      batch: true,
      atomic: true,
      tags: true,
      scan: true,
      pubSub: true,
      locks: true,
      evictable: false, // eviction is server-side (maxmemory-policy)
      durable: options.durable ?? false,
      scope: 'cluster',
    };
  }

  // ══════════════════════════════════════════════════════════════════════════
  // Lifecycle & health
  // ══════════════════════════════════════════════════════════════════════════

  /** Idempotent. Connects (when lazy) and verifies the server answers PING. */
  public async start(ctx: OperationContext): Promise<void> {
    if (this.started) return;
    if (this.stopped) throw new CacheError('RedisAdapter was stopped and cannot be restarted', 'ADAPTER_UNAVAILABLE', { adapterId: this.id, retryable: false });
    await this.call(ctx, 'connect', async () => {
      if (this.c.status === 'wait') await this.c.connect();
      await this.c.ping();
    });
    this.started = true;
  }

  /** Idempotent. Releases leases, closes the subscriber, and quits an OWNED client (never an injected one). */
  public async stop(ctx: OperationContext): Promise<void> {
    if (this.stopped) return;
    this.stopped = true;
    for (const lease of [...this.leases]) lease.release();
    this.handlers.clear();
    const closers: Array<Promise<unknown>> = [];
    if (this.sub) closers.push(this.sub.quit().catch(() => this.sub?.disconnect()));
    if (this.owned) closers.push(this.c.quit().catch(() => this.c.disconnect()));
    const budget = ctx.deadline !== undefined ? Math.max(0, ctx.deadline - this.now()) : 2_000;
    await Promise.race([Promise.allSettled(closers), new Promise((r) => setTimeout(r, budget).unref?.())]);
    if (this.owned) this.c.disconnect(); // hard close if QUIT did not finish within the budget
    this.sub?.disconnect();
  }

  /** PING round-trip; `degraded` when slow or the connection is not `ready`. Never throws. */
  public async health(ctx: OperationContext): Promise<AdapterHealth> {
    const t0 = this.now();
    try {
      await this.call(ctx, 'ping', () => this.c.ping());
      const latencyMs = this.now() - t0;
      if (this.c.status !== 'ready') return { status: 'degraded', reason: `connection status: ${this.c.status}`, latencyMs };
      return latencyMs > this.degradedLatencyMs
        ? { status: 'degraded', reason: `slow PING (${latencyMs} ms)`, latencyMs }
        : { status: 'healthy', latencyMs };
    } catch (e) {
      return { status: 'unavailable', reason: e instanceof Error ? e.message : String(e) };
    }
  }

  // ══════════════════════════════════════════════════════════════════════════
  // ICacheAdapter
  // ══════════════════════════════════════════════════════════════════════════

  public async get(key: CacheKey, ctx: OperationContext): Promise<EncodedEntry | undefined> {
    const dk = this.dk(key);
    const buf = await this.call(ctx, 'get', () => this.c.getBuffer(dk));
    return buf ? this.parse(buf, dk) : undefined;
  }

  public async getMany(keys: readonly CacheKey[], ctx: OperationContext): Promise<ReadonlyMap<CacheKey, EncodedEntry>> {
    const out = new Map<CacheKey, EncodedEntry>();
    const unique = [...new Set(keys)];
    for (const part of chunk(unique, MULTI_KEY_CHUNK)) {
      const dks = part.map((k) => this.dk(k));
      const bufs = await this.call(ctx, 'getMany', () =>
        // MGET is multi-slot unsafe in Cluster; per-key GETs are auto-pipelined per node instead.
        this.isCluster ? Promise.all(dks.map((dk) => this.c.getBuffer(dk))) : this.c.mgetBuffer(...dks),
      );
      bufs.forEach((buf, i) => {
        if (!buf) return;
        const entry = this.parse(buf, dks[i]!);
        if (entry) out.set(part[i]!, entry);
      });
    }
    return out;
  }

  public async set(key: CacheKey, entry: EncodedEntry, options: AdapterWriteOptions, ctx: OperationContext): Promise<WriteOutcome> {
    return this.write(key, entry, options, ctx);
  }

  public async setMany(entries: ReadonlyMap<CacheKey, EncodedEntry>, options: AdapterWriteOptions, ctx: OperationContext): Promise<BatchWriteOutcome> {
    const results = new Map<CacheKey, WriteOutcome | CacheError>();
    for (const part of chunk([...entries], CONCURRENT_WRITES)) {
      const settled = await Promise.allSettled(part.map(([k, e]) => this.write(k, e, options, ctx)));
      settled.forEach((s, i) => {
        const key = part[i]![0];
        results.set(key, s.status === 'fulfilled' ? s.value : this.fail(s.reason, ctx, 'setMany'));
      });
      if (ctx.signal.aborted) break;
    }
    return { results };
  }

  public async delete(key: CacheKey, ctx: OperationContext): Promise<boolean> {
    const dk = this.dk(key);
    return (await this.call(ctx, 'delete', () => this.c.unlink(dk))) > 0;
  }

  public async deleteMany(keys: readonly CacheKey[], ctx: OperationContext): Promise<number> {
    let removed = 0;
    for (const part of chunk([...new Set(keys)], MULTI_KEY_CHUNK)) {
      const dks = part.map((k) => this.dk(k));
      const counts = await this.call(ctx, 'deleteMany', () =>
        this.isCluster ? Promise.all(dks.map((dk) => this.c.unlink(dk))) : this.c.unlink(...dks).then((n) => [n]),
      );
      removed += counts.reduce((a, b) => a + b, 0);
    }
    return removed;
  }

  public async has(key: CacheKey, ctx: OperationContext): Promise<boolean> {
    const dk = this.dk(key);
    return (await this.call(ctx, 'has', () => this.c.exists(dk))) > 0;
  }

  /** Replaces the Redis TTL only. (The entry header's logical expiry is the engine's concern.) */
  public async touch(key: CacheKey, ttlMs: DurationMs, ctx: OperationContext): Promise<boolean> {
    const dk = this.dk(key);
    return (await this.call(ctx, 'touch', () => this.c.pexpire(dk, this.ttl(ttlMs)))) === 1;
  }

  // ══════════════════════════════════════════════════════════════════════════
  // IAtomicAdapter
  // ══════════════════════════════════════════════════════════════════════════

  /**
   * Writes only if the stored entry still has the `expected` token (`null` ⇒ the key must not exist).
   * Tokens are the SHA-1 of the stored frame, so they need no extra keys and survive restarts.
   */
  public async compareAndSet(key: CacheKey, entry: EncodedEntry, expected: CasToken | null, options: AdapterWriteOptions, ctx: OperationContext): Promise<WriteOutcome> {
    return this.write(key, entry, options, ctx, expected ?? '');
  }

  /** Atomic counter in its own key space (never mixed with enveloped entries). */
  public async increment(key: CacheKey, delta: number, ttlMs: DurationMs | undefined, ctx: OperationContext): Promise<number> {
    if (!Number.isInteger(delta)) throw this.policy('increment delta must be an integer');
    const nk = this.nk(key);
    const ttl = ttlMs === undefined ? 0 : this.ttl(ttlMs);
    return this.call(ctx, 'increment', () => this.c.ocIncr(nk, delta, ttl));
  }

  // ══════════════════════════════════════════════════════════════════════════
  // ITaggableAdapter / IScannableAdapter
  // ══════════════════════════════════════════════════════════════════════════

  /** Deletes every entry carrying `tag` whose key starts with `namespacePrefix`. Returns entries removed. */
  public async deleteByTag(tag: Tag, namespacePrefix: string, ctx: OperationContext): Promise<number> {
    const index = this.tk(tag);
    let cursor = '0';
    let removed = 0;
    do {
      const [next, members] = await this.call(ctx, 'deleteByTag', () => this.c.sscan(index, cursor, 'COUNT', 500));
      cursor = next;
      const mine = members.filter((m) => m.startsWith(namespacePrefix));
      if (mine.length > 0) {
        removed += await this.deleteMany(mine as CacheKey[], ctx);
        await this.call(ctx, 'deleteByTag', () => this.c.srem(index, ...mine));
      }
    } while (cursor !== '0');
    return removed;
  }

  public async *scan(prefix: string, options: { readonly batchSize?: number }, ctx: OperationContext): AsyncIterable<CacheKey> {
    const pattern = `${this.prefix}d:${globEscape(prefix)}*`;
    const count = Math.max(10, options.batchSize ?? 200);
    const nodes: Redis[] = this.isCluster ? (this.c as unknown as Cluster).nodes('master') : [this.c];
    for (const node of nodes) {
      let cursor = '0';
      do {
        const [next, keys] = await this.call(ctx, 'scan', () => node.scan(cursor, 'MATCH', pattern, 'COUNT', count));
        cursor = next;
        for (const rk of keys) yield rk.slice(this.prefix.length + 2) as CacheKey;
      } while (cursor !== '0');
    }
  }

  public async deleteByPrefix(prefix: string, ctx: OperationContext): Promise<number> {
    let removed = 0;
    let batch: CacheKey[] = [];
    for await (const key of this.scan(prefix, { batchSize: MULTI_KEY_CHUNK }, ctx)) {
      batch.push(key);
      if (batch.length >= MULTI_KEY_CHUNK) {
        removed += await this.deleteMany(batch, ctx);
        batch = [];
      }
    }
    if (batch.length > 0) removed += await this.deleteMany(batch, ctx);
    return removed;
  }

  // ══════════════════════════════════════════════════════════════════════════
  // IPubSubAdapter
  // ══════════════════════════════════════════════════════════════════════════

  public async publish(channel: string, message: Bytes, ctx: OperationContext): Promise<void> {
    const name = this.ch(channel);
    await this.call(ctx, 'publish', () => this.c.publish(name, Buffer.from(message)));
  }

  /** Handlers are isolated (a throwing handler never affects others). ioredis re-subscribes after reconnects. */
  public async subscribe(channel: string, handler: (message: Bytes) => void): Promise<Unsubscribe> {
    if (this.stopped) throw new CacheError('RedisAdapter is stopped', 'ADAPTER_UNAVAILABLE', { adapterId: this.id, retryable: false });
    const name = this.ch(channel);
    const sub = this.subscriber();
    let set = this.handlers.get(name);
    if (!set) this.handlers.set(name, (set = new Set()));
    set.add(handler);
    if (set.size === 1) {
      try {
        await sub.subscribe(name);
      } catch (e) {
        set.delete(handler);
        if ((set as any).size === 0) this.handlers.delete(name);
        throw CacheError.from(e, 'ADAPTER_UNAVAILABLE', { adapterId: this.id });
      }
    }
    return () => {
      const current = this.handlers.get(name);
      if (!current?.delete(handler)) return;
      if (current.size === 0) {
        this.handlers.delete(name);
        void sub.unsubscribe(name).catch(() => undefined);
      }
    };
  }

  // ══════════════════════════════════════════════════════════════════════════
  // ILockAdapter
  // ══════════════════════════════════════════════════════════════════════════

  /**
   * Single-instance lease lock (SET NX PX) with a monotonically increasing fencing token. Pair the token
   * with `WriteCondition{kind:'if-newer'}` or check `lease.lost` before writing. For stronger guarantees
   * across failovers use a Redlock-style multi-instance quorum — this is the standard single-Redis lock.
   *
   * @returns `undefined` when the lock was not acquired within `waitMs` (not an error).
   */
  public async acquireLock(resource: string, options: LockOptions, ctx: OperationContext): Promise<IFencedLease | undefined> {
    if (!(options.ttlMs > 0) || options.waitMs < 0) throw this.policy('lock ttlMs must be > 0 and waitMs ≥ 0');
    if (options.ttlMs >= this.fenceTtlMs) throw this.policy('lock ttlMs must be shorter than fenceTtlMs');
    const { lockKey, fenceKey } = this.lockKeys(resource);
    const owner = randomUUID();
    const ttl = this.ttl(options.ttlMs);
    const giveUpAt = this.now() + options.waitMs;
    let delay = 10;

    for (;;) {
      const token = await this.call(ctx, 'lock', () => this.c.ocLockAcq(lockKey, fenceKey, owner, ttl, this.fenceTtlMs));
      if (token > 0) {
        const lease: RedisLease = new RedisLease(
          resource,
          BigInt(token),
          ttl,
          options.autoRenew ?? false,
          {
            renew: async (ms) => (await this.c.ocLockRenew(lockKey, owner, this.ttl(ms))) === 1,
            release: async () => void (await this.c.ocLockRel(lockKey, owner)),
            onDone: () => this.leases.delete(lease),
          },
          this.now,
        );
        this.leases.add(lease);
        return lease;
      }
      if (this.now() + delay > giveUpAt) return undefined;
      await sleep(Math.round(delay * (0.5 + Math.random() / 2)), ctx.signal); // jittered backoff, abortable
      delay = Math.min(delay * 2, 100);
    }
  }

  // ══════════════════════════════════════════════════════════════════════════
  // Internals
  // ══════════════════════════════════════════════════════════════════════════

  private async write(key: CacheKey, entry: EncodedEntry, o: AdapterWriteOptions, ctx: OperationContext, cas?: string): Promise<WriteOutcome> {
    const ttl = this.ttl(o.ttlMs);
    const frame = encodeFrame(entry);
    if (frame.byteLength > this.maxValueBytes) return { stored: false, reason: 'too-large' };
    const dk = this.dk(key);
    const tags = entry.header.tags;

    const stored = await this.call(ctx, 'set', async () => {
      // Index first: an interrupted write may orphan an index member, never an untagged entry.
      if (tags.length > 0) await Promise.all(tags.map((t) => this.c.ocTagAdd(this.tk(t), key, ttl)));
      if (cas !== undefined) return (await this.c.ocCas(dk, cas, ttl, frame)) === 1;
      const cond = o.condition;
      if (!cond) return (await this.c.set(dk, frame, 'PX', ttl)) === 'OK';
      switch (cond.kind) {
        case 'if-absent':
          return (await this.c.set(dk, frame, 'PX', ttl, 'NX')) === 'OK';
        case 'if-present':
          return (await this.c.set(dk, frame, 'PX', ttl, 'XX')) === 'OK';
        case 'if-cas':
          return (await this.c.ocCas(dk, cond.token, ttl, frame)) === 1;
        case 'if-newer':
          return (await this.c.ocSetNewer(dk, cond.generation, ttl, frame)) === 1;
      }
    });
    return stored
      ? { stored: true, ...(this.withTokens ? { casToken: tokenOf(frame) } : {}) }
      : { stored: false, reason: 'condition-failed' };
  }

  /** Parses a frame; an unreadable frame is a miss (and is unlinked so it cannot fail forever). */
  private parse(buf: Buffer, redisKey: string): EncodedEntry | undefined {
    try {
      return decodeFrame(buf, this.withTokens ? tokenOf(buf) : undefined);
    } catch (e) {
      this.warn('discarding unreadable cache frame', e);
      void this.c.unlink(redisKey).catch(() => undefined);
      return undefined;
    }
  }

  private subscriber(): Redis {
    if (this.sub) return this.sub;
    const sub = (this.c as unknown as Redis).duplicate();
    sub.on('messageBuffer', (channel: Buffer, message: Buffer) => {
      const set = this.handlers.get(channel.toString());
      if (!set) return;
      for (const handler of [...set]) {
        try {
          handler(new Uint8Array(message));
        } catch (e) {
          this.warn('pub/sub handler threw', e);
        }
      }
    });
    sub.on('error', (e: Error) => this.warn('redis subscriber error', e));
    return (this.sub = sub);
  }

  /** Runs a Redis operation: honours the abort signal and maps every failure to a `CacheError`. */
  private async call<R>(ctx: OperationContext, op: string, fn: () => Promise<R>): Promise<R> {
    if (ctx.signal.aborted) throw this.fail(undefined, ctx, op);
    try {
      return await abortable(ctx.signal, fn());
    } catch (e) {
      throw this.fail(e, ctx, op);
    }
  }

  private fail(e: unknown, ctx: OperationContext, op: string): CacheError {
    if (e instanceof CacheError) return e;
    if (ctx.signal.aborted) {
      const deadline = ctx.deadline !== undefined && this.now() >= ctx.deadline;
      return new CacheError(deadline ? 'Deadline exceeded' : 'Operation aborted', deadline ? 'DEADLINE_EXCEEDED' : 'ABORTED', {
        adapterId: this.id, retryable: false, cause: e,
      });
    }
    const message = e instanceof Error ? e.message : String(e);
    const code: CacheErrorCode = /timed? ?out|timeout/i.test(message) ? 'ADAPTER_TIMEOUT' : 'ADAPTER_UNAVAILABLE';
    // Programming/configuration faults: don't retry; wrong-type/syntax are bugs, not outages (don't trip breakers).
    const bug = /WRONGTYPE|syntax error|wrong number of arguments/i.test(message);
    const auth = /NOAUTH|WRONGPASS|NOPERM/i.test(message);
    return new CacheError(`Redis ${op} failed: ${message}`, code, {
      adapterId: this.id,
      cause: e,
      ...(bug || auth ? { retryable: false } : {}),
      ...(bug ? { countsAsFailure: false } : {}),
    });
  }

  private policy(message: string): CacheError {
    return new CacheError(message, 'POLICY_VIOLATION', { adapterId: this.id, retryable: false });
  }

  private ttl(ms: DurationMs): number {
    if (!Number.isFinite(ms) || ms <= 0) throw this.policy('ttlMs must be a positive finite number');
    return Math.max(1, Math.floor(ms));
  }

  private checked(redisKey: string): string {
    if (Buffer.byteLength(redisKey) > MAX_KEY_BYTES) throw this.policy(`key exceeds ${MAX_KEY_BYTES} bytes`);
    return redisKey;
  }

  private dk(key: CacheKey): string {
    return this.checked(`${this.prefix}d:${key}`);
  }
  private nk(key: CacheKey): string {
    return this.checked(`${this.prefix}n:${key}`);
  }
  private tk(tag: Tag): string {
    return this.checked(`${this.prefix}i:tag:${tag}`);
  }
  private ch(channel: string): string {
    return `${this.prefix}c:${channel}`;
  }
  /** Lock and fencing keys share a hash tag so the two-key script is valid in Redis Cluster. */
  private lockKeys(resource: string): { lockKey: string; fenceKey: string } {
    const tag = createHash('sha1').update(resource).digest('hex').slice(0, 16);
    return {
      lockKey: this.checked(`${this.prefix}l:{${tag}}:${resource}`),
      fenceKey: this.checked(`${this.prefix}f:{${tag}}:${resource}`),
    };
  }
}
