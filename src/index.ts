// index.ts




// Core runtime & orchestration
export {
  CacheEngine,
  CacheEngineBuilder,
} from "./core/CacheEngine";
export { createCacheScope,  } from "./core/lib/scoped-cache"; //  Provides Capability-based sharing of a global cache engine.
export { TierOrchestrator, type TierOrchestratorOptions } from "./core/lib/tier-orchestrator";
export { CacheError } from "./core/lib/error"; // Cache error instance

/** Object Cache In-built Adapters */
export { MemoryAdapter} from "./adapters/memory/MemoryAdapter"


/** Types Contract */
export type {
  ICacheAdapter,
  ITypedCache,
  TierSpec,
  CacheEngineConfig,
  ExtendedCacheEngineConfig,
  // ...other consumer contracts 
} from "./types";

/** Hooks */
export { CompressionCacheHook} from "./hooks/compression/CompressionCache.Hook"


// Helpers and Utilities
export { singleton } from "./core/lib/utils";
export { generateCacheKey } from "./utils/generateCacheKey";
export { fetched, notFound, uncacheable} from "./utils/fetchResultConstructors"
export { createCache, type CreateCacheOptions , type CreatedCache} from "./utils/createCache"

import { CacheEngine, CacheEngineBuilder } from "./core/CacheEngine";
import { ExtendedCacheEngineConfig } from "./types";

/** Entry point. */
export function createCacheEngine(config: ExtendedCacheEngineConfig): CacheEngine {
  return new CacheEngine(config);
}


/** Entry point for fluent configuration. */
export function cacheEngineBuilder(base: Pick<ExtendedCacheEngineConfig, 'serviceName' | 'environment'>): CacheEngineBuilder {
  return new CacheEngineBuilder(base);
}


