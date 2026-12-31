import type {
    AdapterCapabilities,
    AdapterHealth,
    AdapterWriteOptions,
    BatchWriteOutcome,
    CacheEvent,
    CacheKey,
    CircuitSnapshot,
    EncodedEntry,
    IBreakerRegistry,
    ICacheAdapter,
    IClock,
    IOperationContextFactory,
    IResilienceExecutor,
    ITierOrchestrator,
    OperationContext,
    ResilienceProfile,
    Tag,
    TieredReadResult,
    TieringPolicy,
    TierProvenance,
    TierSpec,
    TierStatus,
    WriteOutcome,
} from './../../types';
import { BreakerRegistry, ResilienceExecutor } from './circuit.breaker';
import { OperationContextFactory } from './context';
import { CacheError } from './error';
import { adapterGuards } from './guards';
import { SystemClock } from './runtime.execution';
import { HashKeyRedactor } from './telemetry';
import { definedOnly } from './utils';

export interface TierOrchestratorOptions {
  /** Adapter id (metrics label / breaker name). Default `'tiered'`. */
  readonly id?: string;
  /** Ordered FASTEST → SLOWEST. The last writable tier is the source of truth ("authoritative"). */
  readonly tiers: readonly TierSpec[];
  readonly policy?: Partial<TieringPolicy>;
  /** Per-tier protection when a tier has no `resilience` of its own. Default: 1.5 s timeout. */
  readonly defaultTierProfile?: ResilienceProfile;
  readonly resilience?: IResilienceExecutor;
  readonly breakers?: IBreakerRegistry;
  readonly clock?: IClock;
  readonly contexts?: IOperationContextFactory;
}

type SkipReason = 'circuit-open' | 'disabled' | 'error' | 'timeout';
type Outcomes = Map<CacheKey, WriteOutcome | CacheError>;

interface QueuedWrite {
  readonly tier: TierSpec;
  readonly key: CacheKey;
  readonly entry: EncodedEntry;
}

/** Thrown inside race reads to mean "this tier had nothing". */
class TierMiss {}

const SCOPE_RANK = { isolate: 0, host: 1, cluster: 2 } as const;
const MAX_TRACKED = 10_000;
const WRITE_BEHIND_BATCH = 50;
const DEGRADED_EVENT_INTERVAL_MS = 5_000;

/**
 * Multi-tier (hybrid) cache: an {@link ICacheAdapter} that composes other adapters (Composite pattern).
 * The engine treats `L1 ▸ L2 ▸ L3` exactly like a single backend.
 *
 * ### Behaviour
 * - **Reads** probe tiers fastest → slowest (`sequential`) or all at once (`race`). A hit is *promoted*
 *   into faster tiers in the background according to {@link TieringPolicy.promotion}.
 * - **Writes** follow `write-through` (all tiers), `write-behind` (fastest now, rest via a bounded queue)
 *   or `write-around` (authoritative tier only; faster copies are dropped). `inclusion: 'exclusive'`
 *   stores each entry in exactly one tier (the fastest that accepts it).
 * - **Fault isolation**: every tier call runs under its own breaker/timeout (`tier:<name>`). A failing
 *   tier is skipped (reported in {@link TierProvenance.skipped}) unless it is `required`.
 * - **Invalidation is never silently partial**: deletes/tag/prefix invalidations hit EVERY tier and throw
 *   if any tier fails, because a tier that missed a delete would resurrect stale data later.
 * - Pending write-behind items for a deleted key are discarded so they cannot resurrect it.
 *
 * ### Limitations (by design)
 * - `demoteOnEvict` is not supported (adapters expose no eviction callback); it is ignored.
 * - `exclusive` inclusion only makes sense when all tiers share the same scope (e.g. both `cluster`).
 * - `race` reads do not cancel the losing tiers' in-flight requests.
 * - Capabilities: `tags`/`scan` are advertised only when EVERY tier supports them; `atomic`/`locks` never.
 */
export class TierOrchestrator implements ITierOrchestrator {
  public readonly id: string;
  public readonly kind = 'tiered';
  public readonly capabilities: AdapterCapabilities;
  public readonly policy: TieringPolicy;

  private readonly specs: readonly TierSpec[];
  private readonly toggles = new Map<string, { read: boolean; write: boolean }>();
  private readonly resilience: IResilienceExecutor;
  private readonly breakers: IBreakerRegistry;
  private readonly profile: ResilienceProfile;
  private readonly clock: IClock;
  private readonly contexts: IOperationContextFactory;
  private readonly redactor = new HashKeyRedactor();

  private sink: (event: CacheEvent) => void = () => {};
  private readonly lastDegraded = new Map<string, number>();
  private readonly tombstones = new Map<CacheKey, number>();
  private readonly hitCounters = new Map<CacheKey, { n: number; first: number }>();

  private readonly queue = new Map<string, QueuedWrite>();
  private worker?: Promise<void>;
  private spaceWaiters: Array<() => void> = [];

  constructor(options: TierOrchestratorOptions) {
    if (options.tiers.length === 0) throw this.config('TierOrchestrator needs at least one tier');
    const names = new Set<string>();
    for (const t of options.tiers) {
      if (names.has(t.name)) throw this.config(`Duplicate tier name "${t.name}"`);
      names.add(t.name);
      this.toggles.set(t.name, { read: t.readEnabled !== false, write: t.writeEnabled !== false });
    }
    this.id = options.id ?? 'tiered';
    this.specs = [...options.tiers];
    this.policy = {
      read: 'sequential',
      write: 'write-through',
      promotion: { kind: 'always' },
      inclusion: 'inclusive',
      ...definedOnly(options.policy),
    };
    this.breakers = options.breakers ?? new BreakerRegistry();
    this.resilience = options.resilience ?? new ResilienceExecutor(this.breakers);
    this.profile = options.defaultTierProfile ?? { timeoutMs: 1_500 };
    this.clock = options.clock ?? new SystemClock();
    this.contexts = options.contexts ?? new OperationContextFactory();

    const caps = this.specs.map((t) => t.adapter.capabilities);
    this.capabilities = {
      maxKeyBytes: Math.min(...caps.map((c) => c.maxKeyBytes)),
      maxValueBytes: Math.max(...caps.map((c) => c.maxValueBytes)),
      nativeTtl: caps.every((c) => c.nativeTtl),
      batch: true,
      atomic: false,
      tags: this.specs.every((t) => adapterGuards.isTaggable(t.adapter)),
      scan: this.specs.every((t) => adapterGuards.isScannable(t.adapter)),
      pubSub: false,
      locks: false,
      evictable: false,
      durable: caps.some((c) => c.durable),
      scope: caps.reduce<AdapterCapabilities['scope']>((w, c) => (SCOPE_RANK[c.scope] > SCOPE_RANK[w] ? c.scope : w), 'isolate'),
    };
  }

  // ── ITierOrchestrator surface ─────────────────────────────────────────────

  /** Tiers with their CURRENT runtime enable flags. */
  public get tiers(): readonly TierSpec[] {
    return this.specs.map((t) => ({ ...t, readEnabled: this.canRead(t), writeEnabled: this.canWrite(t) }));
  }

  /** Receives `tier-promoted` / `tier-degraded` events (the engine wires this to its telemetry). */
  public setEventSink(sink: (event: CacheEvent) => void): void {
    this.sink = sink;
  }

  public setTierEnabled(tier: string, enabled: { readonly read?: boolean; readonly write?: boolean }): void {
    const t = this.toggles.get(tier);
    if (!t) throw this.config(`Unknown tier "${tier}"`);
    if (enabled.read !== undefined) t.read = enabled.read;
    if (enabled.write !== undefined) t.write = enabled.write;
  }

  public async getWithProvenance(key: CacheKey, ctx: OperationContext): Promise<TieredReadResult | undefined> {
    const startedAt = this.clock.now();
    const skipped: Array<{ tier: string; reason: SkipReason }> = [];

    if (this.policy.read === 'race') {
      const attempts = this.specs.map(async (tier, index) => {
        const entry = await this.readTier(tier, key, ctx, skipped);
        if (!entry) throw new TierMiss();
        return { tier, index, entry };
      });
      try {
        const w = await Promise.any(attempts);
        return this.result(w.tier, w.index, w.entry, key, startedAt, skipped);
      } catch (e) {
        const real = e instanceof AggregateError ? e.errors.find((x) => !(x instanceof TierMiss)) : e;
        if (real !== undefined && !(real instanceof TierMiss)) throw real;
        return undefined;
      }
    }

    for (let i = 0; i < this.specs.length; i++) {
      const tier = this.specs[i]!;
      const entry = await this.readTier(tier, key, ctx, skipped);
      if (entry) return this.result(tier, i, entry, key, startedAt, skipped);
    }
    return undefined;
  }

  // ── ICacheAdapter ─────────────────────────────────────────────────────────

  public async start(ctx: OperationContext): Promise<void> {
    const started: TierSpec[] = [];
    for (const t of this.specs) {
      try {
        await t.adapter.start(ctx);
        started.push(t);
      } catch (e) {
        if (t.required) {
          for (const s of started.reverse()) await s.adapter.stop(ctx).catch(() => undefined);
          throw CacheError.from(e, 'ADAPTER_UNAVAILABLE', { tier: t.name, adapterId: t.adapter.id });
        }
        // Optional tier failed to start: boot without it (re-create the engine to retry it).
        this.toggles.set(t.name, { read: false, write: false });
        this.degraded(t, e);
      }
    }
  }

  public async stop(ctx: OperationContext): Promise<void> {
    const errors: unknown[] = [];
    await this.flushPending(ctx).catch((e) => errors.push(e));
    for (const t of [...this.specs].reverse()) await t.adapter.stop(ctx).catch((e) => errors.push(e));
    if (errors.length > 0) {
      throw new CacheError(`${errors.length} tier(s) failed to stop cleanly`, 'ADAPTER_UNAVAILABLE', { retryable: false, cause: new AggregateError(errors) });
    }
  }

  public async health(ctx: OperationContext): Promise<AdapterHealth> {
    const results = await Promise.all(this.specs.map((t) => this.probe(t, ctx)));
    const down = (h: AdapterHealth): boolean => h.status === 'unavailable';
    if (results.every(down) || this.specs.some((t, i) => t.required && down(results[i]!))) {
      return { status: 'unavailable', reason: 'all or a required tier is unavailable' };
    }
    const bad = this.specs.filter((_, i) => results[i]!.status !== 'healthy').map((t) => t.name);
    if (bad.length > 0) return { status: 'degraded', reason: `degraded tiers: ${bad.join(', ')}` };
    return { status: 'healthy', latencyMs: Math.max(...results.map((h) => (h.status === 'healthy' ? h.latencyMs : 0))) };
  }

  public async status(ctx: OperationContext): Promise<readonly TierStatus[]> {
    const snapshots = this.breakers.all();
    return Promise.all(
      this.specs.map(async (t): Promise<TierStatus> => {
        const name = `tier:${t.name}`;
        const circuit: CircuitSnapshot = snapshots.find((c) => c.name === name) ?? {
          name, state: 'closed', failureRate: 0, slowCallRate: 0, callsInWindow: 0,
        };
        return {
          name: t.name,
          health: await this.probe(t, ctx),
          circuit,
          readEnabled: this.canRead(t),
          writeEnabled: this.canWrite(t),
          ...(adapterGuards.isEvictable(t.adapter) ? { usage: t.adapter.usage() } : {}),
        };
      }),
    );
  }

  public async get(key: CacheKey, ctx: OperationContext): Promise<EncodedEntry | undefined> {
    return (await this.getWithProvenance(key, ctx))?.entry;
  }

  public async getMany(keys: readonly CacheKey[], ctx: OperationContext): Promise<ReadonlyMap<CacheKey, EncodedEntry>> {
    const startedAt = this.clock.now();
    const found = new Map<CacheKey, EncodedEntry>();
    let remaining = [...keys];
    for (let i = 0; i < this.specs.length && remaining.length > 0; i++) {
      const tier = this.specs[i]!;
      if (!this.canRead(tier)) continue;
      const ask = remaining;
      let res: ReadonlyMap<CacheKey, EncodedEntry>;
      try {
        res = await this.exec(tier, ctx, (c) => tier.adapter.getMany(ask, c));
      } catch (e) {
        if (ctx.signal.aborted || tier.required) throw e;
        this.degraded(tier, e);
        continue;
      }
      const hits = new Map<CacheKey, EncodedEntry>();
      for (const [k, entry] of res) {
        if (this.expired(entry)) continue;
        found.set(k, entry);
        hits.set(k, entry);
      }
      if (hits.size > 0) this.promote(hits, i, startedAt);
      remaining = remaining.filter((k) => !found.has(k));
    }
    return found;
  }

  public async set(key: CacheKey, entry: EncodedEntry, options: AdapterWriteOptions, ctx: OperationContext): Promise<WriteOutcome> {
    const outcome = (await this.writeTiers(new Map([[key, entry]]), options, ctx)).get(key);
    if (outcome instanceof Error) throw outcome;
    return outcome ?? { stored: false };
  }

  public async setMany(entries: ReadonlyMap<CacheKey, EncodedEntry>, options: AdapterWriteOptions, ctx: OperationContext): Promise<BatchWriteOutcome> {
    return { results: await this.writeTiers(entries, options, ctx) };
  }

  public async delete(key: CacheKey, ctx: OperationContext): Promise<boolean> {
    this.forget([key]);
    const results = await this.fanOut(ctx, (t, c) => t.adapter.delete(key, c));
    return results.some(Boolean);
  }

  public async deleteMany(keys: readonly CacheKey[], ctx: OperationContext): Promise<number> {
    this.forget(keys);
    const results = await this.fanOut(ctx, (t, c) => t.adapter.deleteMany(keys, c));
    return Math.max(0, ...results); // tiers hold overlapping copies: max, not sum
  }

  public async has(key: CacheKey, ctx: OperationContext): Promise<boolean> {
    for (const tier of this.specs) {
      if (!this.canRead(tier)) continue;
      try {
        if (await this.exec(tier, ctx, (c) => tier.adapter.has(key, c))) return true;
      } catch (e) {
        if (ctx.signal.aborted || tier.required) throw e;
        this.degraded(tier, e);
      }
    }
    return false;
  }

  public async touch(key: CacheKey, ttlMs: number, ctx: OperationContext): Promise<boolean> {
    const writable = this.specs.filter((t) => this.canWrite(t));
    const settled = await Promise.allSettled(
      writable.map((t) => this.exec(t, ctx, (c) => t.adapter.touch(key, this.tierTtl(t, ttlMs), c))),
    );
    let touched = false;
    settled.forEach((s, i) => {
      if (s.status === 'fulfilled') touched = touched || s.value;
      else if (writable[i]!.required) throw s.reason;
      else this.degraded(writable[i]!, s.reason);
    });
    return touched;
  }

  /** Requires every tier to be taggable (see `capabilities.tags`). */
  public async deleteByTag(tag: Tag, namespacePrefix: string, ctx: OperationContext): Promise<number> {
    this.purgeQueue((q) => q.key.startsWith(namespacePrefix) && q.entry.header.tags.includes(tag));
    const results = await this.fanOut(ctx, (t, c) => {
      if (!adapterGuards.isTaggable(t.adapter)) throw this.unsupported(t, 'tag deletion');
      return t.adapter.deleteByTag(tag, namespacePrefix, c);
    });
    return Math.max(0, ...results);
  }

  /** Requires every tier to be scannable (see `capabilities.scan`). */
  public async deleteByPrefix(prefix: string, ctx: OperationContext): Promise<number> {
    this.purgeQueue((q) => q.key.startsWith(prefix));
    const results = await this.fanOut(ctx, (t, c) => {
      if (!adapterGuards.isScannable(t.adapter)) throw this.unsupported(t, 'prefix deletion');
      return t.adapter.deleteByPrefix(prefix, c);
    });
    return Math.max(0, ...results);
  }

  /** Iterates the authoritative (slowest scannable) tier. */
  public async *scan(prefix: string, options: { readonly batchSize?: number }, ctx: OperationContext): AsyncIterable<CacheKey> {
    const tier = [...this.specs].reverse().find((t) => adapterGuards.isScannable(t.adapter));
    if (!tier || !adapterGuards.isScannable(tier.adapter)) throw this.unsupported(this.specs[0]!, 'scan');
    yield* tier.adapter.scan(prefix, options, ctx);
  }

  /** Waits until write-behind queues are empty (graceful shutdown, tests). */
  public async flushPending(ctx: OperationContext): Promise<void> {
    while (this.queue.size > 0 || this.worker) {
      if (ctx.signal.aborted) throw new CacheError('Aborted while flushing write-behind queue', 'ABORTED', { retryable: false });
      this.kick();
      await this.worker;
    }
  }

  // ══════════════════════════════════════════════════════════════════════════
  // Reads & promotion
  // ══════════════════════════════════════════════════════════════════════════

  private async readTier(tier: TierSpec, key: CacheKey, ctx: OperationContext, skipped: Array<{ tier: string; reason: SkipReason }>): Promise<EncodedEntry | undefined> {
    if (!this.canRead(tier)) {
      skipped.push({ tier: tier.name, reason: 'disabled' });
      return undefined;
    }
    try {
      const entry = await this.exec(tier, ctx, (c) => tier.adapter.get(key, c));
      return entry && !this.expired(entry) ? entry : undefined;
    } catch (e) {
      if (ctx.signal.aborted || tier.required) throw e;
      skipped.push({ tier: tier.name, reason: this.reasonOf(e) });
      this.degraded(tier, e);
      return undefined;
    }
  }

  private result(tier: TierSpec, index: number, entry: EncodedEntry, key: CacheKey, startedAt: number, skipped: Array<{ tier: string; reason: SkipReason }>): TieredReadResult {
    const promotedTo = this.promote(new Map([[key, entry]]), index, startedAt);
    const provenance: TierProvenance = {
      tier: tier.name,
      adapterId: tier.adapter.id,
      ...(promotedTo.length > 0 ? { promotedTo } : {}),
      ...(skipped.length > 0 ? { skipped: [...skipped] } : {}),
    };
    return { entry, provenance };
  }

  /** Schedules background copies of `hits` into faster tiers; returns the target tier names. */
  private promote(hits: ReadonlyMap<CacheKey, EncodedEntry>, hitIndex: number, startedAt: number): readonly string[] {
    const p = this.policy.promotion;
    if (hitIndex === 0 || p.kind === 'never') return [];
    const now = this.clock.now();
    const eligible = new Map<CacheKey, EncodedEntry>();
    for (const [k, e] of hits) {
      if (e.header.expiresAt - now <= 0) continue;
      if (p.kind === 'on-nth-hit' && !this.reachedThreshold(k, p.hits, p.windowMs)) continue;
      eligible.set(k, e);
    }
    const targets = this.specs.slice(0, hitIndex).filter((t) => this.canWrite(t));
    if (eligible.size === 0 || targets.length === 0) return [];
    void this.runPromotion(eligible, targets, this.specs[hitIndex]!, startedAt).catch(() => undefined);
    return targets.map((t) => t.name);
  }

  private async runPromotion(eligible: ReadonlyMap<CacheKey, EncodedEntry>, targets: readonly TierSpec[], hitTier: TierSpec, startedAt: number): Promise<void> {
    // Skip keys deleted after this read began (prevents resurrecting invalidated data).
    const live = new Map([...eligible].filter(([k]) => (this.tombstones.get(k) ?? 0) < startedAt));
    if (live.size === 0) return;
    const ttlMs = Math.max(...[...live.values()].map((e) => e.header.expiresAt - this.clock.now()));
    if (ttlMs <= 0) return;
    const bg = this.contexts.create({ priority: 'background', timeoutMs: 5_000 });

    const settled = await Promise.allSettled(targets.map((t) => this.writeTier(t, live, { ttlMs }, bg, false)));
    const fullyPromoted = new Set(live.keys());
    settled.forEach((s, i) => {
      const t = targets[i]!;
      if (s.status === 'rejected') {
        this.degraded(t, s.reason);
        fullyPromoted.clear();
        return;
      }
      for (const [k, o] of s.value) {
        if (o instanceof Error || !o.stored) fullyPromoted.delete(k);
        else this.sink({ type: 'tier-promoted', redactedKey: this.redactor.redact(k), from: hitTier.name, to: t.name });
      }
    });
    if (this.policy.inclusion === 'exclusive' && fullyPromoted.size > 0) {
      await this.exec(hitTier, bg, (c) => hitTier.adapter.deleteMany([...fullyPromoted], c)).catch(() => undefined);
    }
  }

  private reachedThreshold(key: CacheKey, hits: number, windowMs: number): boolean {
    const now = this.clock.now();
    const c = this.hitCounters.get(key);
    if (!c || now - c.first > windowMs) {
      this.bounded(this.hitCounters, key, { n: 1, first: now });
      return hits <= 1;
    }
    c.n += 1;
    return c.n >= hits;
  }

  // ══════════════════════════════════════════════════════════════════════════
  // Writes
  // ══════════════════════════════════════════════════════════════════════════

  private async writeTiers(entries: ReadonlyMap<CacheKey, EncodedEntry>, o: AdapterWriteOptions, ctx: OperationContext): Promise<Outcomes> {
    const writable = this.specs.filter((t) => this.canWrite(t));
    if (writable.length === 0) throw new CacheError('No writable tier is enabled', 'ADAPTER_UNAVAILABLE', { retryable: true });
    const authoritative = writable[writable.length - 1]!;
    const faster = writable.slice(0, -1);

    if (this.policy.inclusion === 'exclusive') return this.writeExclusive(entries, o, ctx, writable);

    switch (this.policy.write) {
      case 'write-around': {
        const res = await this.writeTier(authoritative, entries, o, ctx, true);
        await this.dropFromTiers(faster, this.storedKeys(res), ctx);
        return res;
      }
      case 'write-behind': {
        if (o.condition) throw new CacheError('Conditional writes are not supported with write-behind', 'UNSUPPORTED_CAPABILITY', { retryable: false });
        const res = await this.writeTier(writable[0]!, entries, o, ctx, false);
        for (const t of writable.slice(1)) for (const [k, e] of entries) await this.enqueue({ tier: t, key: k, entry: e });
        return res;
      }
      case 'write-through':
      default: {
        if (o.condition) {
          // Decide on the source of truth first; replicate to faster tiers only what it accepted.
          const res = await this.writeTier(authoritative, entries, o, ctx, true);
          const ok = this.storedKeys(res);
          if (ok.length > 0 && faster.length > 0) {
            const subset = new Map(ok.map((k) => [k, entries.get(k)!] as const));
            await Promise.allSettled(faster.map((t) => this.writeTier(t, subset, o, ctx, false)));
          }
          return res;
        }
        const settled = await Promise.allSettled(writable.map((t) => this.writeTier(t, entries, o, ctx, false)));
        const maps: Outcomes[] = [];
        let firstError: unknown;
        settled.forEach((s, i) => {
          if (s.status === 'fulfilled') return void maps.push(s.value);
          if (writable[i]!.required) throw s.reason;
          this.degraded(writable[i]!, s.reason);
          firstError ??= s.reason;
        });
        if (maps.length === 0) throw firstError;
        return this.merge(entries, maps);
      }
    }
  }

  /** Exclusive inclusion: each entry lives in the fastest tier that accepts it; other copies are dropped. */
  private async writeExclusive(entries: ReadonlyMap<CacheKey, EncodedEntry>, o: AdapterWriteOptions, ctx: OperationContext, writable: readonly TierSpec[]): Promise<Outcomes> {
    const out: Outcomes = new Map();
    for (const [k, e] of entries) {
      const target = writable.find((t) => this.fits(t, e)) ?? writable[writable.length - 1]!;
      const res = await this.writeTier(target, new Map([[k, e]]), o, ctx, true);
      out.set(k, res.get(k) ?? { stored: false });
      if (this.storedKeys(res).length > 0) await this.dropFromTiers(writable.filter((t) => t !== target), [k], ctx);
    }
    return out;
  }

  /** Writes to one tier, honouring `maxEntryBytes` and the tier's TTL policy. Throws on tier failure. */
  private async writeTier(tier: TierSpec, entries: ReadonlyMap<CacheKey, EncodedEntry>, o: AdapterWriteOptions, ctx: OperationContext, conditional: boolean): Promise<Outcomes> {
    const out: Outcomes = new Map();
    const fit = new Map<CacheKey, EncodedEntry>();
    for (const [k, e] of entries) {
      if (this.fits(tier, e)) fit.set(k, e);
      else out.set(k, { stored: false, reason: 'too-large' });
    }
    if (fit.size === 0) return out;
    const adapterOpts: AdapterWriteOptions = {
      ttlMs: this.tierTtl(tier, o.ttlMs),
      ...(conditional && o.condition ? { condition: o.condition } : {}),
    };
    if (fit.size === 1) {
      const [k, e] = fit.entries().next().value as [CacheKey, EncodedEntry];
      out.set(k, await this.exec(tier, ctx, (c) => tier.adapter.set(k, e, adapterOpts, c)));
      return out;
    }
    const res = await this.exec(tier, ctx, (c) => tier.adapter.setMany(fit, adapterOpts, c));
    for (const k of fit.keys()) {
      out.set(k, res.results.get(k) ?? new CacheError('Tier returned no result for key', 'ADAPTER_UNAVAILABLE', { tier: tier.name }));
    }
    return out;
  }

  private merge(entries: ReadonlyMap<CacheKey, EncodedEntry>, maps: readonly Outcomes[]): Outcomes {
    const merged: Outcomes = new Map();
    for (const k of entries.keys()) {
      const outs = maps.map((m) => m.get(k)).filter((x): x is WriteOutcome | CacheError => x !== undefined);
      const ok = outs.find((x): x is WriteOutcome => !(x instanceof Error) && x.stored);
      merged.set(k, ok ?? outs[0] ?? { stored: false });
    }
    return merged;
  }

  private storedKeys(res: Outcomes): CacheKey[] {
    return [...res].filter(([, o]) => !(o instanceof Error) && o.stored).map(([k]) => k);
  }

  /** Best-effort removal of now-stale faster copies (write-around / exclusive). */
  private async dropFromTiers(tiers: readonly TierSpec[], keys: readonly CacheKey[], ctx: OperationContext): Promise<void> {
    if (keys.length === 0 || tiers.length === 0) return;
    this.forget(keys);
    await Promise.allSettled(tiers.map((t) => this.exec(t, ctx, (c) => t.adapter.deleteMany(keys, c))));
  }

  // ── write-behind queue ────────────────────────────────────────────────────

  private async enqueue(item: QueuedWrite): Promise<void> {
    const id = `${item.tier.name}\u0000${item.key}`;
    this.queue.delete(id); // newer write replaces (and re-orders) an older queued one
    const max = this.policy.writeBehind?.maxQueueDepth ?? 10_000;
    const overflow = this.policy.writeBehind?.overflow ?? 'drop-oldest';
    while (this.queue.size >= max) {
      if (overflow === 'drop-oldest') {
        this.queue.delete(this.queue.keys().next().value as string);
        break;
      }
      if (overflow === 'reject') throw new CacheError('Write-behind queue is full', 'BULKHEAD_REJECTED', { retryable: true });
      await new Promise<void>((resolve) => this.spaceWaiters.push(resolve)); // 'block'
    }
    this.queue.set(id, item);
    this.kick();
  }

  private kick(): void {
    if (this.worker) return;
    this.worker = this.drainQueue().finally(() => {
      this.worker = undefined;
      if (this.queue.size > 0) this.kick();
    });
  }

  private async drainQueue(): Promise<void> {
    while (this.queue.size > 0) {
      const batch: QueuedWrite[] = [];
      for (const [id, item] of this.queue) {
        if (batch.length >= WRITE_BEHIND_BATCH) break;
        batch.push(item);
        this.queue.delete(id);
      }
      this.releaseWaiters();

      const byTier = new Map<TierSpec, QueuedWrite[]>();
      for (const item of batch) byTier.set(item.tier, [...(byTier.get(item.tier) ?? []), item]);
      const bg = this.contexts.create({ priority: 'background', timeoutMs: 10_000 });
      await Promise.allSettled(
        [...byTier].map(async ([tier, items]) => {
          const now = this.clock.now();
          const live = items.filter((i) => i.entry.header.expiresAt > now);
          if (live.length === 0 || !this.canWrite(tier)) return;
          const ttlMs = Math.max(...live.map((i) => i.entry.header.expiresAt - now));
          try {
            await this.writeTier(tier, new Map(live.map((i) => [i.key, i.entry] as const)), { ttlMs }, bg, false);
          } catch (e) {
            this.degraded(tier, e); // cache semantics: a lost replica write is a future miss, not data loss
          }
        }),
      );
    }
  }

  private purgeQueue(predicate: (q: QueuedWrite) => boolean): void {
    for (const [id, q] of this.queue) if (predicate(q)) this.queue.delete(id);
    this.releaseWaiters();
  }

  private releaseWaiters(): void {
    this.spaceWaiters.splice(0).forEach((r) => r());
  }

  // ══════════════════════════════════════════════════════════════════════════
  // Helpers
  // ══════════════════════════════════════════════════════════════════════════

  /** Runs `fn` on EVERY tier; attempts all, then throws the first failure (invalidation must not be partial). */
  private async fanOut<R>(ctx: OperationContext, fn: (t: TierSpec, c: OperationContext) => Promise<R> | R): Promise<R[]> {
    const settled = await Promise.allSettled(this.specs.map((t) => this.exec(t, ctx, async (c) => fn(t, c))));
    const values: R[] = [];
    let failure: unknown;
    settled.forEach((s, i) => {
      if (s.status === 'fulfilled') return void values.push(s.value);
      this.degraded(this.specs[i]!, s.reason);
      failure ??= s.reason;
    });
    if (failure !== undefined) throw failure;
    return values;
  }

  /** One tier call under that tier's own breaker/timeout/retry. Errors carry `tier` and `adapterId`. */
  private async exec<R>(tier: TierSpec, ctx: OperationContext, fn: (ctx: OperationContext) => Promise<R>): Promise<R> {
    try {
      return await this.resilience.execute(
        `tier:${tier.name}`,
        tier.resilience ?? this.profile,
        (signal) => fn(this.contexts.derive(ctx, { signal })),
        ctx,
      );
    } catch (e) {
      throw CacheError.from(e, ctx.signal.aborted ? 'ABORTED' : 'ADAPTER_UNAVAILABLE', { tier: tier.name, adapterId: tier.adapter.id });
    }
  }

  private async probe(tier: TierSpec, ctx: OperationContext): Promise<AdapterHealth> {
    try {
      return await tier.adapter.health(ctx);
    } catch (e) {
      return { status: 'unavailable', reason: e instanceof Error ? e.message : String(e) };
    }
  }

  private canRead(t: TierSpec): boolean {
    return this.toggles.get(t.name)!.read;
  }

  private canWrite(t: TierSpec): boolean {
    return this.toggles.get(t.name)!.write;
  }

  private fits(t: TierSpec, e: EncodedEntry): boolean {
    return t.maxEntryBytes === undefined || e.payload.byteLength <= t.maxEntryBytes;
  }

  private expired(e: EncodedEntry): boolean {
    return e.header.expiresAt > 0 && this.clock.now() >= e.header.expiresAt;
  }

  /** Tier TTL = min(ttl × factor, maxTtlMs): usually L1 ≪ L2, bounding L1 staleness. */
  private tierTtl(t: TierSpec, ttlMs: number): number {
    return Math.max(1, Math.floor(Math.min(ttlMs * (t.ttl?.factor ?? 1), t.ttl?.maxTtlMs ?? Infinity)));
  }

  private forget(keys: readonly CacheKey[]): void {
    const now = this.clock.now();
    for (const k of keys) this.bounded(this.tombstones, k, now);
    const doomed = new Set(keys);
    this.purgeQueue((q) => doomed.has(q.key));
  }

  private bounded<V>(map: Map<CacheKey, V>, key: CacheKey, value: V): void {
    map.delete(key);
    map.set(key, value);
    if (map.size > MAX_TRACKED) map.delete(map.keys().next().value as CacheKey);
  }

  private reasonOf(e: unknown): SkipReason {
    const code = (e as { code?: string } | null)?.code;
    if (code === 'CIRCUIT_OPEN') return 'circuit-open';
    if (code === 'ADAPTER_TIMEOUT' || code === 'DEADLINE_EXCEEDED') return 'timeout';
    return 'error';
  }

  /** Rate-limited `tier-degraded` event (one per tier+reason per interval). */
  private degraded(tier: TierSpec, error: unknown): void {
    const reason = this.reasonOf(error);
    const id = `${tier.name}:${reason}`;
    const now = this.clock.now();
    if (now - (this.lastDegraded.get(id) ?? 0) < DEGRADED_EVENT_INTERVAL_MS) return;
    this.lastDegraded.set(id, now);
    this.sink({ type: 'tier-degraded', tier: tier.name, reason: `${reason}: ${error instanceof Error ? error.message : String(error)}` });
  }

  private config(message: string): CacheError {
    return new CacheError(message, 'POLICY_VIOLATION', { retryable: false });
  }

  private unsupported(t: TierSpec, what: string): CacheError {
    return new CacheError(`Tier "${t.name}" does not support ${what}`, 'UNSUPPORTED_CAPABILITY', { retryable: false, tier: t.name });
  }
}
