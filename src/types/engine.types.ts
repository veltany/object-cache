import type {
    Awaitable,
    Bytes,
    CacheEngineConfig,
    CacheKey,
    CallerContext,
    DataSafetyPolicy,
    DistributedConfig,
    EngineCollaborators,
    ExecutionPolicy,
    ExtendedNamespaceDefinition,
    FailureMode,
    ICacheAdapter,
    IDistributedEvictionCoordinator,
    IntegritySeal,
    InvalidationTarget,
    NamespaceDefaults,
    OperationContext,
    ResilienceProfile
} from './shared.types';
import type { EntryCodec } from './../core/lib/entry-codec';
import type { EpochTracker } from './../core/lib/epochs';
import type { Instrumentation } from './../core/lib/telemetry';
import type { FetchCostTracker } from './../core/lib/utils';

/*
 * ── DESIGN AMENDMENTS ────────────────────────────────────────────────────────
 * The additions below are required by the production implementation. They are
 * declared here as *extensions* so `@types` stays untouched; fold them into
 * `@types` when convenient (they are all backwards compatible).
 */

/** Everything an integrity sealer needs. `headerBytes` is the canonical header WITHOUT its seal. */
export interface IntegrityMaterial {
  readonly key: CacheKey;
  readonly headerBytes: Bytes;
  readonly payload: Bytes;
}

/**
 * Computes/verifies {@link IntegritySeal}s (`EntryHeader.integrity`).
 * Implementations MUST bind key + header + payload and compare in constant time.
 */
export interface IIntegritySealer {
  readonly algorithm: IntegritySeal['algorithm'];
  /** Id of the key used for NEW seals (HMAC rotation). */
  readonly keyId?: string;
  seal(material: IntegrityMaterial): Awaitable<Bytes>;
  verify(material: IntegrityMaterial, seal: IntegritySeal): Awaitable<boolean>;
}

/** `CacheEngineConfig` + integrity sealer. */
export interface ExtendedCacheEngineConfig extends CacheEngineConfig {
  /** Defaults to an unkeyed SHA-256 sealer. Provide an HMAC sealer to resist malicious backend writers. */
  readonly integrity?: IIntegritySealer;
  /**
   * @since 2.1.0
   *  'reuse' (default): equivalent definitions are reused, structural differences throw.
'replace': always hot-swaps the definition, so a schema you edit takes effect without restarting. Handles created earlier keep working with the old one.
'strict': the old behaviour, which requires the same schema instance. */
  readonly namespaceRedefinition?: 'reuse' | 'replace' | 'strict';

  /** Auto start at first use instead of await start() */

  readonly autoStart?: boolean
}



/** Engine configuration after defaults are applied. */
export interface ResolvedSettings {
  readonly serviceName: string;
  readonly safety: DataSafetyPolicy;
  readonly execution: ExecutionPolicy;
  readonly adapterResilience: ResilienceProfile;
  readonly defaults: NamespaceDefaults;
  readonly failureMode: FailureMode;
  readonly distributed?: DistributedConfig;
}

/**
 * Narrow surface `TypedCache` needs from the engine. Keeps the handle decoupled from the concrete
 * engine class (no circular imports, trivially mockable in tests).
 *
 * @internal
 */
export interface EngineInternals {
  readonly collaborators: EngineCollaborators;
  readonly settings: ResolvedSettings;
  readonly codec: EntryCodec;
  readonly obs: Instrumentation;
  /** Present only when `distributed.epochs` is configured. */
  readonly epochs?: EpochTracker;
  readonly coordinator?: IDistributedEvictionCoordinator;
  readonly fetchCosts: FetchCostTracker;

  /** Builds a context whose signal also fires on engine shutdown. */
  createContext(caller?: CallerContext): OperationContext;
  /** Resolves (and lazily starts) the backend for a namespace. */
  backendFor(definition: ExtendedNamespaceDefinition<unknown>): Promise<ICacheAdapter>;
  /** Rejects new work unless the engine is serving; tracks in-flight work for graceful drain. */
  admit<R>(operation: () => Promise<R>, priority?: OperationContext['priority']): Promise<R>;
  /** Best-effort cluster announcement; never throws. */
  announce(target: InvalidationTarget, ctx: OperationContext): Promise<void>;
}
