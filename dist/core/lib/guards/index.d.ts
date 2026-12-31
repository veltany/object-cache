import type { IAdapterCapabilityGuards, ICacheAdapter, ITierOrchestrator } from './../../../types';
/**
 * Feature detection per the design contract: a capability flag AND the method must both be present.
 * (Never `instanceof` — adapters may be proxies/decorators.)
 */
export declare const adapterGuards: IAdapterCapabilityGuards;
/** True when `a` is a composite {@link ITierOrchestrator}. */
export declare function isTierOrchestrator(a: ICacheAdapter): a is ITierOrchestrator;
/**
 * Flattens a backend into its leaf adapters (orchestrators are expanded recursively).
 * Used for lifecycle metrics, local-eviction fan-out and lock discovery.
 */
export declare function leafAdapters(backend: ICacheAdapter): ICacheAdapter[];
//# sourceMappingURL=index.d.ts.map