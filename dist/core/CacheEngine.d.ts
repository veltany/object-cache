import type { CacheEvent, CacheStatsSnapshot, CallerContext, DataSafetyPolicy, DistributedConfig, EngineCollaborators, EngineHealth, EngineInternals, EngineState, ExecutionPolicy, ExtendedCacheEngineConfig, ExtendedNamespaceDefinition, FailureMode, ICacheAdapter, ICacheEngine, ICacheEngineBuilder, ICacheHook, ICacheTelemetry, IIntegritySealer, IKeyStrategy, IRuntimeServices, ISerializer, ISynchronizationProvider, ITierOrchestrator, ITypedCache, InvalidationTarget, NamespaceDefaults, OperationContext, ReconcileReport, ResilienceProfile, ResolvedSettings, ShutdownOptions, Tag, Unsubscribe } from './../types';
import { DistributedEvictionCoordinator } from './lib/distributed';
import { EntryCodec } from './lib/entry-codec';
import { EpochTracker } from './lib/epochs';
import { Instrumentation } from './lib/telemetry';
import { FetchCostTracker } from './lib/utils';
/**
 * Structural validation of a configuration. Returns ALL problems (not just the first) so operators
 * fix them in one pass. Used by the builder and the engine constructor.
 */
export declare function collectConfigViolations(config: Partial<ExtendedCacheEngineConfig>): string[];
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
export declare class CacheEngine implements ICacheEngine, EngineInternals {
    private readonly config;
    readonly collaborators: EngineCollaborators;
    readonly settings: ResolvedSettings;
    readonly codec: EntryCodec;
    readonly obs: Instrumentation;
    readonly epochs?: EpochTracker;
    readonly coordinator?: DistributedEvictionCoordinator;
    readonly fetchCosts: FetchCostTracker;
    private _state;
    private readonly registry;
    private readonly shutdownAbort;
    /** Namespace-specific backends, started lazily on first use and stopped on shutdown. */
    private readonly extraBackends;
    private readonly telemetry;
    private inFlight;
    private idleWaiters;
    private startPromise?;
    private shutdownPromise?;
    constructor(config: ExtendedCacheEngineConfig);
    get state(): EngineState;
    /**
     * Validates policy, starts the backend and (if configured) the distributed coordinator.
     * Idempotent and concurrency-safe. On failure everything already started is rolled back, the
     * engine returns to `created`, and the error is rethrown.
     */
    start(ctx?: CallerContext): Promise<void>;
    private doStart;
    /**
     * Graceful shutdown: stop admitting work → wait for in-flight operations (≤ `drainTimeoutMs`) →
     * drain background tasks → flush write-behind → stop coordinator → stop backends (reverse order).
     * After the timeout, the engine-wide abort signal cancels whatever is still running.
     * Idempotent. Errors during teardown are collected and rethrown AFTER all steps ran.
     */
    shutdown(options: ShutdownOptions): Promise<void>;
    private doShutdown;
    /**
     * Registers a namespace. Idempotent for IDENTICAL definitions; a conflicting redefinition throws.
     * Data-safety policy (required hooks per sensitivity, serializer existence…) is enforced here.
     * changelog:
     * @since 2.1.0
     * namespace() now compares the fields that define a namespace (schemaVersion, serializer, sensitivity, hooks, maxValueBytes, multiTenant, backend id) and ignores the schema instance. If they match, you get the existing handle back.
     */
    namespace<T>(definition: ExtendedNamespaceDefinition<T>): ITypedCache<T>;
    namespaces(): readonly string[];
    /** Invalidates `tag` in every namespace; all namespaces are attempted, then the first failure is thrown. */
    invalidateByTag(tag: Tag, options?: CallerContext): Promise<void>;
    /**
     * Probes every tier and re-evaluates `ready ⇄ degraded` (any non-healthy tier ⇒ degraded).
     * Probes honour the supplied signal/timeout; a failing probe is reported, never thrown.
     */
    health(caller?: CallerContext): Promise<EngineHealth>;
    /** Rolling aggregates enriched with live circuit and single-flight state. */
    stats(): CacheStatsSnapshot;
    on(listener: (event: CacheEvent) => void, filter?: {
        readonly types?: readonly CacheEvent['type'][];
    }): Unsubscribe;
    /** Operator controls (incident response). */
    readonly ops: {
        /** Takes a tier in/out of rotation. Requires a tiered backend. */
        setTierEnabled: (tier: string, enabled: {
            read?: boolean;
            write?: boolean;
        }) => void;
        forceOpenCircuit: (name: string, reason: string) => void;
        resetCircuit: (name: string) => void;
        /** Runs an anti-entropy pass now. Without distributed config there is nothing to reconcile. */
        reconcile: () => Promise<ReconcileReport>;
    };
    [Symbol.asyncDispose](): Promise<void>;
    /** @internal Context whose signal also fires on engine shutdown. */
    createContext(caller?: CallerContext): OperationContext;
    /** @internal */
    backendFor(def: ExtendedNamespaceDefinition<unknown>): Promise<ICacheAdapter>;
    /**
     * @internal Admission control. Foreground work is accepted only in `ready`/`degraded`; background
     * work (SWR refreshes) is also accepted while draining so queued refreshes can finish.
     */
    admit<R>(operation: () => Promise<R>, priority?: OperationContext['priority']): Promise<R>;
    /** @internal Best-effort: bus failures are reported, never thrown (reconciliation/TTL are the safety net). */
    announce(target: InvalidationTarget, ctx: OperationContext): Promise<void>;
    private setState;
    private waitIdle;
    /** Enforces per-namespace structure and data-safety policy. Returns every problem found. */
    private validateNamespace;
    private tierStatus;
    private statusOf;
    /** Adapters private to this node (their contents must be evicted on remote invalidations). */
    private localAdapters;
    private discoverLockProvider;
    private registerGauges;
}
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
export declare class CacheEngineBuilder implements ICacheEngineBuilder {
    private readonly draft;
    private readonly serializers;
    private readonly hooks;
    constructor(base: Pick<ExtendedCacheEngineConfig, 'serviceName' | 'environment'>);
    backend(backend: ICacheAdapter | ITierOrchestrator): this;
    serializer(serializer: ISerializer): this;
    hook(hook: ICacheHook): this;
    namespaceRedefinition(def: ExtendedCacheEngineConfig["namespaceRedefinition"]): this;
    synchronization(provider: ISynchronizationProvider): this;
    distributed(config: DistributedConfig): this;
    telemetry(telemetry: Partial<ICacheTelemetry>): this;
    safety(policy: Partial<DataSafetyPolicy>): this;
    resilience(profile: ResilienceProfile): this;
    keyStrategy(strategy: IKeyStrategy): this;
    integrity(sealer: IIntegritySealer): this;
    runtime(runtime: Partial<IRuntimeServices>): this;
    execution(policy: Partial<ExecutionPolicy>): this;
    defaults(defaults: Partial<NamespaceDefaults>): this;
    failureMode(mode: FailureMode): this;
    /** @throws CacheError `POLICY_VIOLATION` listing every violated rule. */
    build(): CacheEngine;
}
/** Helper constructors for fetcher results. */
export declare function fetched<T>(value: T, overrides?: {
    readonly ttlMs?: number;
    readonly staleTtlMs?: number;
    readonly tags?: readonly Tag[];
}): {
    readonly kind: 'value';
    readonly value: T;
    readonly ttlMs?: number;
    readonly staleTtlMs?: number;
    readonly tags?: readonly Tag[];
};
export declare function notFound<T = never>(): {
    readonly kind: 'not-found';
} & {
    readonly _t?: T;
};
export declare function uncacheable<T>(value: T): {
    readonly kind: 'uncacheable';
    readonly value: T;
};
//# sourceMappingURL=CacheEngine.d.ts.map