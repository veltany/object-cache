import { randomUUID } from 'node:crypto';
import type {
    CacheKey,
    ConsistencyModel,
    DistributedConfig,
    EntryHeader,
    IBackgroundScheduler,
    ICacheAdapter,
    IClock,
    IDistributedEvictionCoordinator,
    IKeyStrategy,
    InvalidationMessage,
    InvalidationTarget,
    IOperationContextFactory,
    OperationContext,
    ReconcileReport,
    Unsubscribe,
} from './../../../types';
import type { EpochTracker } from './../epochs';
import { nsScope, tagScope } from './../epochs';
import { CacheError } from './../error';
import { adapterGuards } from './../guards';
import type { Instrumentation } from './../telemetry';

export interface CoordinatorDeps {
  readonly config: DistributedConfig;
  readonly nodeId: string;
  readonly epochs?: EpochTracker;
  readonly keys: IKeyStrategy;
  readonly clock: IClock;
  readonly scheduler: IBackgroundScheduler;
  readonly contexts: IOperationContextFactory;
  readonly obs: Instrumentation;
  /** Adapters private to this node (isolate/host scope). Shared (cluster) adapters must NOT be listed. */
  readonly localAdapters: () => readonly ICacheAdapter[];
}

const PURGE_BATCH = 200;
const REMOTE_OP_TIMEOUT_MS = 5_000;

/**
 * Layers of defence against stale L1s (see design §11):
 * 1. **Broadcast** — peers drop local copies on a bus message (fast, lossy).
 * 2. **Epochs** — entries carry epochs; a lost message is still caught on the next read.
 * 3. **Reconciliation** — periodic epoch refresh heals missed messages (anti-entropy).
 * 4. **TTL cap** — enforced by tier config (`TierSpec.ttl`), bounding worst-case staleness.
 *
 * Remote messages only ever touch LOCAL adapters: a peer's write already updated the shared tier,
 * so evicting from it would destroy the fresh value.
 */
export class DistributedEvictionCoordinator implements IDistributedEvictionCoordinator {
  public readonly consistency: ConsistencyModel;
  /** True between a successful `start()` and `stop()`. */
  public busConnected = false;
  public lastReconcileAt?: number;

  private unsubscribe?: Unsubscribe;
  private timer?: ReturnType<typeof setInterval>;

  constructor(private readonly d: CoordinatorDeps) {
    this.consistency = d.config.consistency;
  }

  public async start(ctx: OperationContext): Promise<void> {
    await this.d.config.bus.start(ctx);
    this.unsubscribe = this.d.config.bus.subscribe((m) => this.onMessage(m));
    this.busConnected = true;
    this.timer = setInterval(() => {
      this.d.scheduler.schedule({
        name: 'epoch-reconcile',
        dedupeKey: 'epoch-reconcile',
        priority: 'background',
        run: async (signal) => void (await this.reconcile(this.d.contexts.create({ signal }))),
      });
    }, this.d.config.reconcileIntervalMs);
    this.timer.unref?.();
  }

  public async stop(ctx: OperationContext): Promise<void> {
    if (this.timer) clearInterval(this.timer);
    this.unsubscribe?.();
    this.busConnected = false;
    await this.d.config.bus.stop(ctx);
  }

  public async announce(target: InvalidationTarget, ctx: OperationContext): Promise<void> {
    const scope = this.scopeOf(target);
    const epoch = scope ? this.d.config.epochs?.currentCached(scope) : undefined;
    const message: InvalidationMessage = {
      id: randomUUID(),
      originNodeId: this.d.nodeId,
      issuedAt: this.d.clock.now(),
      target,
      ...(epoch !== undefined ? { epoch } : {}),
    };
    try {
      await this.d.config.bus.publish(message, ctx);
    } catch (e) {
      throw CacheError.from(e, 'ADAPTER_UNAVAILABLE', { adapterId: 'invalidation-bus' });
    }
  }

  public isEntryCurrent(_key: CacheKey, header: EntryHeader): boolean {
    return this.d.epochs ? this.d.epochs.verifySync(header) : true;
  }

  public async reconcile(ctx: OperationContext): Promise<ReconcileReport> {
    const started = this.d.clock.monotonic();
    const epochsRefreshed = this.d.epochs ? await this.d.epochs.refreshAll(ctx) : 0;
    this.lastReconcileAt = this.d.clock.now();
    // Epoch-invalid entries are skipped lazily on read, so there is nothing to purge physically.
    return { epochsRefreshed, entriesPurged: 0, durationMs: this.d.clock.monotonic() - started };
  }

  // ── remote handling ───────────────────────────────────────────────────────

  private onMessage(message: InvalidationMessage): void {
    if (message.originNodeId === this.d.nodeId) return; // self-echo
    this.d.obs.invalidation('received', message.target.kind);
    this.d.scheduler.schedule({
      name: 'apply-invalidation',
      dedupeKey: `inv:${message.id}`, // idempotent under redelivery
      priority: 'background',
      run: async (signal) => {
        const ctx = this.d.contexts.create({ signal, timeoutMs: REMOTE_OP_TIMEOUT_MS });
        try {
          await this.apply(message.target, ctx);
        } catch (e) {
          this.d.obs.adapterError('invalidation-apply', CacheError.from(e, 'ADAPTER_UNAVAILABLE'));
        }
      },
    });
  }

  private async apply(target: InvalidationTarget, ctx: OperationContext): Promise<void> {
    const epochs = this.d.epochs;
    switch (target.kind) {
      case 'key':
        await Promise.all(this.d.localAdapters().map((a) => a.deleteMany(target.keys, ctx)));
        return;
      case 'tag':
        if (epochs) await epochs.refresh(tagScope(target.namespace, target.tag), ctx);
        else await this.purgeLocalByTag(target.namespace, target.tag, ctx);
        return;
      case 'namespace':
        if (epochs && target.tenantId === undefined) await epochs.refresh(nsScope(target.namespace), ctx);
        else await this.purgeLocalByPrefix(this.d.keys.namespacePrefix(target.namespace, target.tenantId), ctx);
        return;
      case 'prefix':
        await this.purgeLocalByPrefix(target.prefix, ctx);
        return;
    }
  }

  private async purgeLocalByPrefix(prefix: string, ctx: OperationContext): Promise<void> {
    for (const a of this.d.localAdapters()) {
      if (adapterGuards.isScannable(a)) await a.deleteByPrefix(prefix, ctx);
    }
  }

  private async purgeLocalByTag(namespace: string, tag: string, ctx: OperationContext): Promise<void> {
    const prefix = this.d.keys.namespacePrefix(namespace);
    for (const a of this.d.localAdapters()) {
      if (!adapterGuards.isScannable(a)) continue;
      const doomed: CacheKey[] = [];
      for await (const key of a.scan(prefix, { batchSize: PURGE_BATCH }, ctx)) {
        const entry = await a.get(key, ctx);
        if (entry?.header.tags.includes(tag)) doomed.push(key);
        if (doomed.length >= PURGE_BATCH) await a.deleteMany(doomed.splice(0), ctx);
      }
      if (doomed.length > 0) await a.deleteMany(doomed, ctx);
    }
  }

  private scopeOf(target: InvalidationTarget): string | undefined {
    if (target.kind === 'tag') return tagScope(target.namespace, target.tag);
    if (target.kind === 'namespace') return nsScope(target.namespace);
    return undefined;
  }
}
