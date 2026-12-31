/** Object Cache In-built Adapters */
export * from "./adapters";
export * from "./core/CacheEngine";
/**  Provides Capability-based sharing of a global cache engine. */
export { createCacheScope } from "./core/lib/scoped-cache";
/** Schema adapter for Zod */
export { ZodSchemaAdapter } from "./core/lib/serialization/schema";
export { TierOrchestrator, type TierOrchestratorOptions } from "./core/lib/tier-orchestrator";
export { CacheError } from "./core/lib/error";
/** Types Contract */
export * from "./types/engine.types";
export { singleton } from "./core/lib/utils";
export { generateCacheKey } from "./utils/generateCacheKey";
import { CacheEngine, CacheEngineBuilder } from "./core/CacheEngine";
import { ExtendedCacheEngineConfig } from "./types";
/** Entry point. */
export declare function createCacheEngine(config: ExtendedCacheEngineConfig): CacheEngine;
/** Entry point for fluent configuration. */
export declare function cacheEngineBuilder(base: Pick<ExtendedCacheEngineConfig, 'serviceName' | 'environment'>): CacheEngineBuilder;
//# sourceMappingURL=index.d.ts.map