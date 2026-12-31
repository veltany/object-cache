const hasFn = (target, name) => typeof target[name] === 'function';
/**
 * Feature detection per the design contract: a capability flag AND the method must both be present.
 * (Never `instanceof` — adapters may be proxies/decorators.)
 */
export const adapterGuards = {
    isAtomic: (a) => a.capabilities.atomic && hasFn(a, 'compareAndSet'),
    isTaggable: (a) => a.capabilities.tags && hasFn(a, 'deleteByTag'),
    isScannable: (a) => a.capabilities.scan && hasFn(a, 'scan') && hasFn(a, 'deleteByPrefix'),
    isPubSub: (a) => a.capabilities.pubSub && hasFn(a, 'publish'),
    isLockCapable: (a) => a.capabilities.locks && hasFn(a, 'acquireLock'),
    isEvictable: (a) => a.capabilities.evictable && hasFn(a, 'usage'),
};
/** True when `a` is a composite {@link ITierOrchestrator}. */
export function isTierOrchestrator(a) {
    return Array.isArray(a.tiers) && hasFn(a, 'getWithProvenance');
}
/**
 * Flattens a backend into its leaf adapters (orchestrators are expanded recursively).
 * Used for lifecycle metrics, local-eviction fan-out and lock discovery.
 */
export function leafAdapters(backend) {
    if (!isTierOrchestrator(backend))
        return [backend];
    return backend.tiers.flatMap((t) => leafAdapters(t.adapter));
}
