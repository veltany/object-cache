// index.ts
/** Object Cache In-built Adapters */
//export * from "./adapters";
// LIB
export * from "./core/CacheEngine";
/**  Provides Capability-based sharing of a global cache engine. */
export { createCacheScope } from "./core/lib/scoped-cache";
/** Schema adapter for Zod */
export { ZodSchemaAdapter } from "./core/lib/serialization/schema";
export { TierOrchestrator } from "./core/lib/tier-orchestrator";
// cahe error instance
export { CacheError } from "./core/lib/error";
/** Types Contract */
export * from "./types/engine.types"; // Crucial: Users need ICacheAdapter
// helpers and utils
export { singleton } from "./core/lib/utils";
export { generateCacheKey } from "./utils/generateCacheKey";
import { CacheEngine, CacheEngineBuilder } from "./core/CacheEngine";
/** Entry point. */
export function createCacheEngine(config) {
    return new CacheEngine(config);
}
/** Entry point for fluent configuration. */
export function cacheEngineBuilder(base) {
    return new CacheEngineBuilder(base);
}
