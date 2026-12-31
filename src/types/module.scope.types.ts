
import type {
    DataSensitivity,
    DurationMs,
    ExtendedNamespaceDefinition,
    ICacheAdapter,
    ISchema,
    ITypedCache,
    NamespaceDefaults
} from './shared.types';


/*
 * Capability-based sharing of a global cache engine.
 *
 * The composition root keeps the engine. Each module receives ONLY a `CacheNamespaceFactory`
 * (a "capability"): it can create namespaces under its own name-space and use them, nothing else —
 * no start/shutdown, no health/stats/events, no ops, no other module's data, no raw backends/hooks.
 */

// ════════════════════════════════════════════════════════════════════════════
// Public contracts
// ════════════════════════════════════════════════════════════════════════════

/** What a module's namespaces may do. Everything is optional; defaults are the safe choice. */
export interface CacheScopePolicy {
  /** Max distinct namespaces the module may create. Default 16. */
  readonly maxNamespaces?: number;
  /** Cap on any TTL the module sets (per call, per default, and per fetcher result). */
  readonly maxTtlMs?: DurationMs;
  /** Cap on serialized value size (never above the engine's own limit). */
  readonly maxValueBytes?: number;
  /** Floor for data sensitivity: modules may be stricter, never looser. Default `'internal'`. */
  readonly minSensitivity?: DataSensitivity;
  /** Sustained operations per second (token bucket; batches cost more). Default: unlimited. */
  readonly maxOpsPerSecond?: number;
  /** Serializer ids the module may select. Default: none (the engine default is always used). */
  readonly allowedSerializers?: readonly string[];
  /** Hook ids (e.g. an encryption hook) the module may enable. Default: none. */
  readonly allowedHooks?: readonly string[];
  /** Named backends the module may choose by NAME (never by reference). */
  readonly backends?: Readonly<Record<string, ICacheAdapter>>;
}

/**
 * A module's namespace definition. Differences from the engine's `NamespaceDefinition`:
 * - `schema` is OPTIONAL and owned by the module's domain (omitted ⇒ compile-time typing only; pass the
 *   type argument explicitly: `cache.namespace<Invoice>({...})`).
 * - `backend` is a NAME from the policy's `backends`, not an adapter.
 * - `name` is local; the physical namespace is `<scope>.<name>`.
 */
export interface ScopedNamespaceDefinition<T> {
  readonly name: string;
  readonly schemaVersion: number;
  readonly schema?: ISchema<T>;
  readonly sensitivity?: DataSensitivity;
  readonly serializerId?: string;
  readonly hooks?: readonly string[];
  readonly backend?: string;
  readonly maxValueBytes?: number;
  readonly multiTenant?: boolean;
  readonly defaults?: Partial<NamespaceDefaults>;
}

/** The ONLY thing handed to a module. */
export interface CacheNamespaceFactory {
  /** The module's scope id (also the prefix of every namespace it creates). */
  readonly scope: string;
  /** Idempotent per local name (same `schemaVersion`/`serializerId` ⇒ same handle). */
  namespace<T>(definition: ScopedNamespaceDefinition<T>): ITypedCache<T>;
}

/** Held by the composition root. */
export interface CacheScopeGrant {
  readonly cache: CacheNamespaceFactory;
  /** Irreversibly disables the factory and every handle it produced (they reject with POLICY_VIOLATION). */
  revoke(): void;
  readonly revoked: boolean;
}

/** The only engine capability a scope needs (satisfied by `CacheEngine` and `ICacheEngine`). */
export interface NamespaceHost {
  namespace<T>(definition: ExtendedNamespaceDefinition<T>): ITypedCache<T>;
}
