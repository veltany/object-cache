import { randomUUID } from 'node:crypto';
import { CacheError } from './../core/lib/error';
import { HookRegistry } from './../hooks';
import type {
    AdapterHealth,
    CacheEvent,
    CacheStatsSnapshot,
    CallerContext,
    CircuitSnapshot,
    DataSafetyPolicy,
    DistributedConfig,
    EngineCollaborators,
    EngineHealth,
    EngineInternals,
    EngineState,
    ExecutionPolicy,
    ExtendedCacheEngineConfig,
    ExtendedNamespaceDefinition,
    FailureMode,
    ICacheAdapter,
    ICacheEngine,
    ICacheEngineBuilder,
    ICacheHook,
    ICacheTelemetry,
    IDistributedLockProvider,
    IIntegritySealer,
    IKeyStrategy,
    IRuntimeServices,
    ISerializer,
    ISynchronizationProvider,
    ITierOrchestrator,
    ITypedCache,
    InvalidationTarget,
    NamespaceDefaults,
    OperationContext,
    ReconcileReport,
    ResilienceProfile,
    ResolvedSettings,
    ShutdownOptions,
    Tag,
    TierStatus,
    Unsubscribe,
} from './../types';
import { BreakerRegistry, ResilienceExecutor } from './lib/circuit.breaker';
import { OperationContextFactory } from './lib/context';
import { DistributedEvictionCoordinator } from './lib/distributed';
import { EntryCodec } from './lib/entry-codec';
import { EpochTracker } from './lib/epochs';
import { adapterGuards, isTierOrchestrator, leafAdapters } from './lib/guards';
import { Sha256IntegritySealer } from './lib/integrity';
import { KeyStrategy as EnterpriseKeyStrategy } from './lib/keys';
import { BackgroundScheduler, CpuOffloader, SystemClock, SystemRandom } from './lib/runtime.execution';
import { SerializerRegistry } from './lib/serialization';
import { KeyedMutex, SingleFlight } from './lib/synchronization';
import { Instrumentation, InstrumentedBreakerRegistry, createDefaultTelemetry } from './lib/telemetry';
import { FetchCostTracker, anySignal, definedOnly } from './lib/utils';
import { TypedCache } from './TypedCache';

// ════════════════════════════════════════════════════════════════════════════
// Configuration resolution & validation (section 16)
// ════════════════════════════════════════════════════════════════════════════

const DEFAULT_DRAIN_TIMEOUT_MS = 5_000;
const NAMESPACE_NAME = /^[A-Za-z0-9._-]{1,64}$/;

const DEFAULT_SAFETY: DataSafetyPolicy = {
  maxValueBytes: 1_048_576,
  requireIntegrity: true,
  requiredHooksBySensitivity: {},
  quarantinePoison: true,
  enforceTenantIsolation: false,
  defensiveCopy: true,
  redactKeysInTelemetry: true,
};

const DEFAULT_EXECUTION: ExecutionPolicy = { model: 'inline', backgroundConcurrency: 4, batchChunkSize: 100 };

/**
 * Structural validation of a configuration. Returns ALL problems (not just the first) so operators
 * fix them in one pass. Used by the builder and the engine constructor.
 */
export function collectConfigViolations(config: Partial<ExtendedCacheEngineConfig>): string[] {
  const v: string[] = [];
  if (!config.serviceName?.trim()) v.push('serviceName is required');
  if (!config.environment?.trim()) v.push('environment is required');
  if (!config.backend) v.push('backend is required');
  const maxBytes = config.safety?.maxValueBytes;
  if (maxBytes !== undefined && !(maxBytes > 0)) v.push('safety.maxValueBytes must be > 0');
  const chunkSize = config.execution?.batchChunkSize;
  if (chunkSize !== undefined && !(chunkSize >= 1)) v.push('execution.batchChunkSize must be ≥ 1');
  const dist = config.distributed;
  if (dist) {
    if (!dist.bus) v.push('distributed.bus is required');
    if (!(dist.reconcileIntervalMs > 0)) v.push('distributed.reconcileIntervalMs must be > 0');
    if (dist.tagStrategy === 'epoch' && !dist.epochs) v.push("distributed.tagStrategy 'epoch' requires distributed.epochs");
  }
  if (config.backend && dist?.tagStrategy === 'native' && !leafAdapters(config.backend).some((a) => adapterGuards.isTaggable(a))) {
    v.push("distributed.tagStrategy 'native' requires a backend that supports tag deletion");
  }
  return v;
}

function resolveSettings(config: ExtendedCacheEngineConfig): ResolvedSettings {
  const failureMode: FailureMode = config.failureMode ?? 'fail-open';
  return {
    serviceName: config.serviceName,
    safety: { ...DEFAULT_SAFETY, ...definedOnly(config.safety), redactKeysInTelemetry: true },
    execution: { ...DEFAULT_EXECUTION, ...definedOnly(config.execution) },
    // A bounded default: an unresponsive cache must not stall callers.
    adapterResilience: config.adapterResilience ?? { timeoutMs: 2_000 },
    defaults: {
      ttlMs: 60_000,
      coalesce: 'process',
      failureMode,
      fallback: [{ kind: 'stale-if-error' }],
      ...definedOnly(config.defaults),
    },
    failureMode,
    ...(config.distributed ? { distributed: config.distributed } : {}),
  };
}

// function sameDefinition(a: ExtendedNamespaceDefinition<unknown>, b: ExtendedNamespaceDefinition<unknown>): boolean {
//   if (a === b) return true;
//   const hooksA = [...(a.hooks ?? [])].sort().join('|');
//   const hooksB = [...(b.hooks ?? [])].sort().join('|');
//   return (
//     a.schemaVersion === b.schemaVersion &&
//     a.schema === b.schema &&
//     a.serializerId === b.serializerId &&
//     a.sensitivity === b.sensitivity &&
//     a.backend === b.backend &&
//     a.maxValueBytes === b.maxValueBytes &&
//     a.multiTenant === b.multiTenant &&
//     hooksA === hooksB
//   );
// }


function definitionDiff(a: ExtendedNamespaceDefinition<unknown>, b: ExtendedNamespaceDefinition<unknown>): string[] {
  const diff: string[] = [];
  if (a.schemaVersion !== b.schemaVersion) diff.push('schemaVersion');
  if (a.serializerId !== b.serializerId) diff.push('serializerId');
  if (a.sensitivity !== b.sensitivity) diff.push('sensitivity');
  if (a.maxValueBytes !== b.maxValueBytes) diff.push('maxValueBytes');
  if (a.multiTenant !== b.multiTenant) diff.push('multiTenant');
  if (a.backend?.id !== b.backend?.id) diff.push('backend'); // by id: re-evaluated modules build new adapter instances
  if ([...(a.hooks ?? [])].sort().join('|') !== [...(b.hooks ?? [])].sort().join('|')) diff.push('hooks');
  return diff; // the schema INSTANCE is intentionally not compared
}

interface Registered {
  readonly def: ExtendedNamespaceDefinition<unknown>;
  readonly handle: ITypedCache<unknown>;
}

// ════════════════════════════════════════════════════════════════════════════
// Engine (section 15)
// ════════════════════════════════════════════════════════════════════════════

/**
 * Production {@link ICacheEngine}: composition root, lifecycle owner and gateway.
 *
 * Responsibilities: wiring collaborators, enforcing {@link DataSafetyPolicy} at registration/start,
 * admission control + graceful drain, health/state tracking, telemetry aggregation and operator controls.
 * All per-operation logic lives in {@link TypedCache}; byte handling lives in {@link EntryCodec}.
 *
 * Instances are single-use: once `shutdown()` completes they cannot be restarted.
 *
 * @public
 */
export class CacheEngine implements ICacheEngine, EngineInternals {
  // ── EngineInternals (considered @internal; consumers use ICacheEngine) ────
  public readonly collaborators: EngineCollaborators;
  public readonly settings: ResolvedSettings;
  public readonly codec: EntryCodec;
  public readonly obs: Instrumentation;
  public readonly epochs?: EpochTracker;
  public readonly coordinator?: DistributedEvictionCoordinator;
  public readonly fetchCosts = new FetchCostTracker();

  private _state: EngineState = 'created';
  private readonly registry = new Map<string, Registered>();
  private readonly shutdownAbort = new AbortController();
  /** Namespace-specific backends, started lazily on first use and stopped on shutdown. */
  private readonly extraBackends = new Map<ICacheAdapter, Promise<void>>();
  private readonly telemetry: ICacheTelemetry;
  private inFlight = 0;
  private idleWaiters: Array<() => void> = [];
  private startPromise?: Promise<void>;
  private shutdownPromise?: Promise<void>;

  constructor(private readonly config: ExtendedCacheEngineConfig) {
    const violations = collectConfigViolations(config);
    if (violations.length > 0) {
      throw new CacheError(`Invalid cache engine configuration:\n - ${violations.join('\n - ')}`, 'POLICY_VIOLATION', { retryable: false });
    }
    this.settings = resolveSettings(config);

    const rt = config.runtime ?? {};
    const clock = rt.clock ?? new SystemClock();
    this.telemetry = createDefaultTelemetry(config.telemetry);
    this.obs = new Instrumentation(this.telemetry, clock);

    // One breaker registry, shared by the resilience executor AND operator controls.
    const breakers = new InstrumentedBreakerRegistry(new BreakerRegistry(), this.obs);

    const serializers = new SerializerRegistry();
    for (const s of config.serializers ?? []) serializers.register(s);
    const hooks = new HookRegistry();
    for (const h of config.hooks ?? []) hooks.register(h);

    const keys: IKeyStrategy =
      config.keyStrategy ?? new EnterpriseKeyStrategy({ appPrefix: config.serviceName, environment: config.environment });

    const cpuOffloader = rt.cpuOffloader ?? (this.settings.execution.model === 'offload-large' ? new CpuOffloader() : undefined);
    const runtime: IRuntimeServices = {
      nodeId: rt.nodeId ?? `${config.serviceName}-${randomUUID().slice(0, 8)}`,
      clock,
      random: rt.random ?? new SystemRandom(),
      // NOTE: `execution.backgroundConcurrency` is honoured only if your scheduler is built with it.
      scheduler: rt.scheduler ?? new BackgroundScheduler(),
      ...(cpuOffloader ? { cpuOffloader } : {}),
      contexts: rt.contexts ?? new OperationContextFactory(),
    };

    const lockProvider = this.discoverLockProvider(config.backend);
    const sync: ISynchronizationProvider =
      config.synchronization ?? {
        singleFlight: new SingleFlight(),
        mutex: new KeyedMutex(),
        ...(lockProvider ? { distributedLock: lockProvider } : {}),
      };

    const integrity: IIntegritySealer = config.integrity ?? new Sha256IntegritySealer();
    this.codec = new EntryCodec({ serializers, hooks, integrity, safety: this.settings.safety, obs: this.obs });

    if (config.distributed?.epochs) {
      this.epochs = new EpochTracker(config.distributed.epochs, config.distributed.consistency);
    }
    if (config.distributed) {
      this.coordinator = new DistributedEvictionCoordinator({
        config: config.distributed,
        nodeId: runtime.nodeId,
        ...(this.epochs ? { epochs: this.epochs } : {}),
        keys,
        clock,
        scheduler: runtime.scheduler,
        contexts: runtime.contexts,
        obs: this.obs,
        localAdapters: () => this.localAdapters(),
      });
    }

    this.collaborators = {
      backend: config.backend,
      keys,
      serializers,
      hooks,
      sync,
      breakers,
      resilience: new ResilienceExecutor(breakers),
      telemetry: this.telemetry,
      runtime,
      ...(this.coordinator ? { distributed: this.coordinator } : {}),
    };
  }

  // ── lifecycle ─────────────────────────────────────────────────────────────

  public get state(): EngineState {
    return this._state;
  }

  /**
   * Validates policy, starts the backend and (if configured) the distributed coordinator.
   * Idempotent and concurrency-safe. On failure everything already started is rolled back, the
   * engine returns to `created`, and the error is rethrown.
   */
  public start(ctx?: CallerContext): Promise<void> {
    if (this._state === 'stopped' || this._state === 'draining') {
      return Promise.reject(new CacheError('A stopped engine cannot be restarted; create a new one', 'ENGINE_NOT_READY', { retryable: false }));
    }
    this.startPromise ??= this.doStart(ctx).catch((e) => {
      this.startPromise = undefined;
      throw e;
    });
    return this.startPromise;
  }


  private async doStart(caller?: CallerContext): Promise<void> {
    if (this._state === 'ready' || this._state === 'degraded') return;
    this.setState('starting');
    const opCtx = this.createContext(caller);
    const rollback: Array<() => Promise<void>> = [];
    try {
      const problems = [...this.registry.values()].flatMap((r) => this.validateNamespace(r.def));
      if (problems.length > 0) {
        throw new CacheError(`Cache policy validation failed:\n - ${problems.join('\n - ')}`, 'POLICY_VIOLATION', { retryable: false });
      }
      await this.collaborators.backend.start(opCtx);
      rollback.push(() => this.collaborators.backend.stop(opCtx));
      if (this.coordinator) {
        await this.coordinator.start(opCtx);
        rollback.push(() => this.coordinator!.stop(opCtx));
      }
      this.registerGauges();
      this.setState('ready');
    } catch (err) {
      for (const undo of rollback.reverse()) await undo().catch(() => undefined);
      this.setState('created');
      throw err instanceof CacheError ? err : CacheError.from(err, 'ADAPTER_UNAVAILABLE');
    }
  }

  /**
   * Graceful shutdown: stop admitting work → wait for in-flight operations (≤ `drainTimeoutMs`) →
   * drain background tasks → flush write-behind → stop coordinator → stop backends (reverse order).
   * After the timeout, the engine-wide abort signal cancels whatever is still running.
   * Idempotent. Errors during teardown are collected and rethrown AFTER all steps ran.
   */
  public shutdown(options: ShutdownOptions): Promise<void> {
    this.shutdownPromise ??= this.doShutdown(options.drainTimeoutMs);
    return this.shutdownPromise;
  }

  private async doShutdown(drainMs: number): Promise<void> {
    if (this.startPromise) await this.startPromise.catch(() => undefined);
    if (this._state === 'created') return void this.setState('stopped');
    if (this._state === 'stopped') return;
    this.setState('draining');

    const rt = this.collaborators.runtime;
    const ctx = rt.contexts.create({ timeoutMs: drainMs });
    const timer = setTimeout(() => this.shutdownAbort.abort(), drainMs);
    timer.unref?.();
    const errors: unknown[] = [];
    const attempt = async (step: () => Promise<unknown>): Promise<void> => {
      try {
        await step();
      } catch (e) {
        errors.push(e);
      }
    };

    try {
      await this.waitIdle(drainMs);
      await attempt(() => rt.scheduler.drain(ctx));
      const backend = this.collaborators.backend;
      if (isTierOrchestrator(backend)) await attempt(() => backend.flushPending(ctx));
      if (this.coordinator) await attempt(() => this.coordinator!.stop(ctx));
      const extras = [...this.extraBackends.entries()].reverse();
      for (const [adapter, started] of extras) await attempt(async () => (await started, adapter.stop(ctx)));
      await attempt(() => backend.stop(ctx));
    } finally {
      clearTimeout(timer);
      this.shutdownAbort.abort();
      this.setState('stopped');
    }
    if (errors.length > 0) {
      throw new CacheError(`Shutdown completed with ${errors.length} error(s)`, 'ADAPTER_UNAVAILABLE', {
        retryable: false,
        cause: new AggregateError(errors),
      });
    }
  }

  // ── namespaces ────────────────────────────────────────────────────────────

  /**
   * Registers a namespace. Idempotent for IDENTICAL definitions; a conflicting redefinition throws.
   * Data-safety policy (required hooks per sensitivity, serializer existence…) is enforced here.
   * changelog:
   * @since 2.1.0
   * namespace() now compares the fields that define a namespace (schemaVersion, serializer, sensitivity, hooks, maxValueBytes, multiTenant, backend id) and ignores the schema instance. If they match, you get the existing handle back.
   */
  public namespace<T>(definition: ExtendedNamespaceDefinition<T>): ITypedCache<T> {
    if (this._state === 'draining' || this._state === 'stopped') {
      throw new CacheError(`Cache engine is ${this._state}`, 'ENGINE_NOT_READY', { retryable: false });
    }
    const def = definition as ExtendedNamespaceDefinition<unknown>;

    const existing = this.registry.get(def.name);
    if (existing) {
         const mode = this.config.namespaceRedefinition ?? 'reuse';
  const diff = definitionDiff(existing.def, def);
  const sameSchema = existing.def.schema === def.schema;
  if (diff.length === 0 && (sameSchema || mode !== 'strict')) {
    if (mode !== 'replace' || sameSchema) return existing.handle as ITypedCache<T>;
    // 'replace' + new schema instance: fall through and hot-swap
  } else if (mode !== 'replace') {
    const what = diff.length > 0 ? `differs in: ${diff.join(', ')}` : 'uses a different schema instance';
    throw new CacheError(
      `Namespace "${def.name}" is already registered and its definition ${what}. ` +
        `Bump schemaVersion for a real change, or set namespaceRedefinition: 'replace' for development.`,
      'POLICY_VIOLATION', { retryable: false });
  }

    }
    const problems = this.validateNamespace(def);
    if (problems.length > 0) {
      throw new CacheError(`Invalid namespace "${def.name}":\n - ${problems.join('\n - ')}`, 'POLICY_VIOLATION', { retryable: false });
    }
    const defaults: NamespaceDefaults = { ...this.settings.defaults, ...definedOnly(def.defaults) };
    const handle = new TypedCache<T>(definition, this, { defaults });
    this.registry.set(def.name, { def, handle: handle as ITypedCache<unknown> });
    return handle;
  }

  public namespaces(): readonly string[] {
    return [...this.registry.keys()];
  }

  /** Invalidates `tag` in every namespace; all namespaces are attempted, then the first failure is thrown. */
  public async invalidateByTag(tag: Tag, options?: CallerContext): Promise<void> {
    const results = await Promise.allSettled([...this.registry.values()].map((r) => r.handle.invalidateByTag(tag, options)));
    const failed = results.find((r): r is PromiseRejectedResult => r.status === 'rejected');
    if (failed) throw failed.reason;
  }

  // ── observability ─────────────────────────────────────────────────────────

  /**
   * Probes every tier and re-evaluates `ready ⇄ degraded` (any non-healthy tier ⇒ degraded).
   * Probes honour the supplied signal/timeout; a failing probe is reported, never thrown.
   */
  public async health(caller?: CallerContext): Promise<EngineHealth> {
    const ctx = this.createContext(caller);
    const tiers = await this.tierStatus(ctx);
    if (this._state === 'ready' || this._state === 'degraded') {
      this.setState(tiers.some((t) => t.health.status !== 'healthy') ? 'degraded' : 'ready');
    }
    return {
      state: this._state,
      tiers,
      circuits: this.collaborators.breakers.all(),
      backgroundPending: this.collaborators.runtime.scheduler.pending,
      ...(this.coordinator
        ? { distributed: { busConnected: this.coordinator.busConnected, ...(this.coordinator.lastReconcileAt !== undefined ? { lastReconcileAt: this.coordinator.lastReconcileAt } : {}) } }
        : {}),
    };
  }

  /** Rolling aggregates enriched with live circuit and single-flight state. */
  public stats(): CacheStatsSnapshot {
    return {
      ...this.telemetry.stats.snapshot(),
      circuits: this.collaborators.breakers.all(),
      singleFlightInFlight: this.collaborators.sync.singleFlight.inFlight,
    };
  }

  public on(listener: (event: CacheEvent) => void, filter?: { readonly types?: readonly CacheEvent['type'][] }): Unsubscribe {
    return this.telemetry.events.on(listener, filter);
  }

  /** Operator controls (incident response). */
  public readonly ops = {
    /** Takes a tier in/out of rotation. Requires a tiered backend. */
    setTierEnabled: (tier: string, enabled: { read?: boolean; write?: boolean }): void => {
      const backend = this.collaborators.backend;
      if (!isTierOrchestrator(backend)) {
        throw new CacheError('setTierEnabled requires a tiered backend', 'UNSUPPORTED_CAPABILITY', { retryable: false });
      }
      backend.setTierEnabled(tier, enabled);
    },
    forceOpenCircuit: (name: string, reason: string): void => this.collaborators.breakers.get(name).forceOpen(reason),
    resetCircuit: (name: string): void => this.collaborators.breakers.get(name).reset(),
    /** Runs an anti-entropy pass now. Without distributed config there is nothing to reconcile. */
    reconcile: async (): Promise<ReconcileReport> =>
      this.coordinator
        ? this.coordinator.reconcile(this.createContext())
        : { epochsRefreshed: 0, entriesPurged: 0, durationMs: 0 },
  };

  public async [Symbol.asyncDispose](): Promise<void> {
    await this.shutdown({ drainTimeoutMs: DEFAULT_DRAIN_TIMEOUT_MS });
  }

  // ── EngineInternals ───────────────────────────────────────────────────────

  /** @internal Context whose signal also fires on engine shutdown. */
  public createContext(caller?: CallerContext): OperationContext {
    return this.collaborators.runtime.contexts.create({
      ...caller,
      signal: anySignal([caller?.signal, this.shutdownAbort.signal]),
    });
  }

  /** @internal */
  public async backendFor(def: ExtendedNamespaceDefinition<unknown>): Promise<ICacheAdapter> {
    const backend = def.backend ?? this.collaborators.backend;
    if (backend === this.collaborators.backend) return backend;
    let started = this.extraBackends.get(backend);
    if (!started) {
      started = backend.start(this.createContext());
      this.extraBackends.set(backend, started);
      started.catch(() => this.extraBackends.delete(backend)); // allow a retry after a failed start
    }
    await started;
    return backend;
  }

  /**
   * @internal Admission control. Foreground work is accepted only in `ready`/`degraded`; background
   * work (SWR refreshes) is also accepted while draining so queued refreshes can finish.
   */
  public async admit<R>(operation: () => Promise<R>, priority?: OperationContext['priority']): Promise<R> {
   
    if (this._state === 'created' && this.config.autoStart) await this.start();
   
    const s = this._state;
    if (!(s === 'ready' || s === 'degraded' || (priority === 'background' && s === 'draining'))) {
      throw new CacheError(`Cache engine is ${s}`, 'ENGINE_NOT_READY', { retryable: s === 'starting' });
    }
    this.inFlight++;
    try {
      return await operation();
    } finally {
      if (--this.inFlight === 0) this.idleWaiters.splice(0).forEach((resolve) => resolve());
    }
  }

  /** @internal Best-effort: bus failures are reported, never thrown (reconciliation/TTL are the safety net). */
  public async announce(target: InvalidationTarget, ctx: OperationContext): Promise<void> {
    if (!this.coordinator) return;
    try {
      await this.coordinator.announce(target, ctx);
      this.obs.invalidation('sent', target.kind);
    } catch (e) {
      this.obs.adapterError('invalidation-bus', CacheError.from(e, 'ADAPTER_UNAVAILABLE'));
    }
  }

  // ── private helpers ───────────────────────────────────────────────────────

  private setState(next: EngineState): void {
    if (next === this._state) return;
    const prev = this._state;
    this._state = next;
    this.obs.engineState(prev, next);
  }

  private waitIdle(timeoutMs: number): Promise<void> {
    if (this.inFlight === 0) return Promise.resolve();
    return new Promise<void>((resolve) => {
      const timer = setTimeout(resolve, timeoutMs);
      timer.unref?.();
      this.idleWaiters.push(() => {
        clearTimeout(timer);
        resolve();
      });
    });
  }

  /** Enforces per-namespace structure and data-safety policy. Returns every problem found. */
  private validateNamespace(def: ExtendedNamespaceDefinition<unknown>): string[] {
    const v: string[] = [];
    if (!NAMESPACE_NAME.test(def.name ?? '')) v.push('name must match [A-Za-z0-9._-]{1,64}');
    if (!Number.isInteger(def.schemaVersion) || def.schemaVersion < 0) v.push('schemaVersion must be a non-negative integer');
    if (typeof def.schema?.validate !== 'function') v.push('schema.validate is required');
    if (def.maxValueBytes !== undefined && !(def.maxValueBytes > 0)) v.push('maxValueBytes must be > 0');
    try {
      this.collaborators.serializers.get(def.serializerId ?? this.collaborators.serializers.defaultId);
    } catch {
      v.push(`serializer "${def.serializerId}" is not registered`);
    }

    const chain = this.collaborators.hooks.activeChain(def.name);
    for (const id of def.hooks ?? []) {
      if (!chain.some((h) => h.id === id)) v.push(`hook "${id}" is declared but not active for this namespace`);
    }
    const sensitivity = def.sensitivity ?? 'internal';
    for (const id of this.settings.safety.requiredHooksBySensitivity[sensitivity] ?? []) {
      const hook = chain.find((h) => h.id === id);
      if (!hook) v.push(`${sensitivity} data requires hook "${id}", which is not active`);
      else if (hook.failurePolicy !== 'fail-closed') v.push(`required hook "${id}" must use failurePolicy 'fail-closed'`);
    }
    return v;
  }

  private async tierStatus(ctx: OperationContext): Promise<readonly TierStatus[]> {
    const backend = this.collaborators.backend;
    if (isTierOrchestrator(backend)) {
      try {
        return await (backend as ITierOrchestrator).status(ctx);
      } catch (e) {
        return [this.statusOf(backend, { status: 'unavailable', reason: e instanceof Error ? e.message : String(e) })];
      }
    }
    let health: AdapterHealth;
    try {
      health = await backend.health(ctx);
    } catch (e) {
      health = { status: 'unavailable', reason: e instanceof Error ? e.message : String(e) };
    }
    return [this.statusOf(backend, health)];
  }

  private statusOf(adapter: ICacheAdapter, health: AdapterHealth): TierStatus {
    const circuit: CircuitSnapshot = this.collaborators.breakers.all().find((c) => c.name === `adapter:${adapter.id}`) ?? {
      name: `adapter:${adapter.id}`,
      state: 'closed',
      failureRate: 0,
      slowCallRate: 0,
      callsInWindow: 0,
    };
    return {
      name: adapter.id,
      health,
      circuit,
      readEnabled: true,
      writeEnabled: true,
      ...(adapterGuards.isEvictable(adapter) ? { usage: adapter.usage() } : {}),
    };
  }

  /** Adapters private to this node (their contents must be evicted on remote invalidations). */
  private localAdapters(): readonly ICacheAdapter[] {
    const all = [this.collaborators.backend, ...this.extraBackends.keys()];
    return all.flatMap(leafAdapters).filter((a) => a.capabilities.scope !== 'cluster');
  }

  private discoverLockProvider(backend: ICacheAdapter): IDistributedLockProvider | undefined {
    const lockable = leafAdapters(backend).find((a) => a.capabilities.scope === 'cluster' && adapterGuards.isLockCapable(a));
    if (!lockable || !adapterGuards.isLockCapable(lockable)) return undefined;
    const adapter = lockable;
    return { acquire: (resource, options, ctx) => adapter.acquireLock(resource, options, ctx) };
  }

  private registerGauges(): void {
    this.obs.gauge('cache.singleflight.inflight', () => this.collaborators.sync.singleFlight.inFlight);
    for (const a of leafAdapters(this.collaborators.backend)) {
      if (adapterGuards.isEvictable(a)) {
        const evictable = a;
        this.obs.gauge('cache.memory.bytes', () => evictable.usage().bytes, { tier: a.id });
      }
    }
  }
}

// ════════════════════════════════════════════════════════════════════════════
// Builder & factories
// ════════════════════════════════════════════════════════════════════════════

type Draft = { -readonly [K in keyof ExtendedCacheEngineConfig]?: ExtendedCacheEngineConfig[K] };

/**
 * Fluent composition root. `build()` validates the whole configuration and reports ALL violations
 * in a single `POLICY_VIOLATION`. Builders are reusable: each `build()` snapshots current state.
 *
 * @example
 * ```ts
 * const engine = cacheEngineBuilder({ serviceName: 'orders', environment: 'prod' })
 *   .backend(tieredL1L2)
 *   .hook(aesGcmHook)
 *   .integrity(new HmacIntegritySealer({ k1: secret }, 'k1'))
 *   .safety({ requiredHooksBySensitivity: { restricted: ['aes-gcm'] }, enforceTenantIsolation: true })
 *   .distributed({ bus, epochs, consistency: { kind: 'eventual', viaBus: true }, reconcileIntervalMs: 30_000, tagStrategy: 'epoch' })
 *   .build();
 * await engine.start();
 * ```
 */
export class CacheEngineBuilder implements ICacheEngineBuilder {
  private readonly draft: Draft;
  private readonly serializers: ISerializer[] = [];
  private readonly hooks: ICacheHook[] = [];

  constructor(base: Pick<ExtendedCacheEngineConfig, 'serviceName' | 'environment'>) {
    this.draft = { serviceName: base.serviceName, environment: base.environment };
  }

  public backend(backend: ICacheAdapter | ITierOrchestrator): this {
    this.draft.backend = backend;
    return this;
  }
  public serializer(serializer: ISerializer): this {
    this.serializers.push(serializer);
    return this;
  }
  public hook(hook: ICacheHook): this {
    this.hooks.push(hook);
    return this;
  }
  public namespaceRedefinition(def: ExtendedCacheEngineConfig["namespaceRedefinition"]){
    this.draft.namespaceRedefinition = def
   return this
  }

  public synchronization(provider: ISynchronizationProvider): this {
    this.draft.synchronization = provider;
    return this;
  }
  public distributed(config: DistributedConfig): this {
    this.draft.distributed = config;
    return this;
  }
  public telemetry(telemetry: Partial<ICacheTelemetry>): this {
    this.draft.telemetry = { ...this.draft.telemetry, ...definedOnly(telemetry) };
    return this;
  }
  public safety(policy: Partial<DataSafetyPolicy>): this {
    this.draft.safety = { ...this.draft.safety, ...definedOnly(policy) };
    return this;
  }
  public resilience(profile: ResilienceProfile): this {
    this.draft.adapterResilience = profile;
    return this;
  }

  // Extras beyond ICacheEngineBuilder ----------------------------------------
  public keyStrategy(strategy: IKeyStrategy): this {
    this.draft.keyStrategy = strategy;
    return this;
  }
  public integrity(sealer: IIntegritySealer): this {
    this.draft.integrity = sealer;
    return this;
  }
  public runtime(runtime: Partial<IRuntimeServices>): this {
    this.draft.runtime = { ...this.draft.runtime, ...definedOnly(runtime) };
    return this;
  }
  public execution(policy: Partial<ExecutionPolicy>): this {
    this.draft.execution = { ...this.draft.execution, ...definedOnly(policy) };
    return this;
  }
  public defaults(defaults: Partial<NamespaceDefaults>): this {
    this.draft.defaults = { ...this.draft.defaults, ...definedOnly(defaults) };
    return this;
  }
  public failureMode(mode: FailureMode): this {
    this.draft.failureMode = mode;
    return this;
  }

  /** @throws CacheError `POLICY_VIOLATION` listing every violated rule. */
  public build(): CacheEngine {
    const config = {
      ...this.draft,
      ...(this.serializers.length > 0 ? { serializers: [...this.serializers] } : {}),
      ...(this.hooks.length > 0 ? { hooks: [...this.hooks] } : {}),
    };
    const violations = collectConfigViolations(config);
    if (violations.length > 0) {
      throw new CacheError(`Engine build failed:\n - ${violations.join('\n - ')}`, 'POLICY_VIOLATION', { retryable: false });
    }
    return new CacheEngine(config as ExtendedCacheEngineConfig);
  }
}

/** Helper constructors for fetcher results. */
export function fetched<T>(
  value: T,
  overrides?: { readonly ttlMs?: number; readonly staleTtlMs?: number; readonly tags?: readonly Tag[] },
): { readonly kind: 'value'; readonly value: T; readonly ttlMs?: number; readonly staleTtlMs?: number; readonly tags?: readonly Tag[] } {
  return { kind: 'value', value, ...definedOnly(overrides) };
}

export function notFound<T = never>(): { readonly kind: 'not-found' } & { readonly _t?: T } {
  return { kind: 'not-found' };
}

export function uncacheable<T>(value: T): { readonly kind: 'uncacheable'; readonly value: T } {
  return { kind: 'uncacheable', value };
}
