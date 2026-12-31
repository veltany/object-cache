import type {
    IAdapterCapabilityGuards,
    IAtomicAdapter,
    ICacheAdapter,
    IEvictableAdapter,
    ILockAdapter,
    IPubSubAdapter,
    IScannableAdapter,
    ITaggableAdapter,
    ITierOrchestrator,
} from './../../../types';

const hasFn = (target: object, name: string): boolean =>
  typeof (target as Record<string, unknown>)[name] === 'function';

/**
 * Feature detection per the design contract: a capability flag AND the method must both be present.
 * (Never `instanceof` — adapters may be proxies/decorators.)
 */
export const adapterGuards: IAdapterCapabilityGuards = {
  isAtomic: (a): a is IAtomicAdapter => a.capabilities.atomic && hasFn(a, 'compareAndSet'),
  isTaggable: (a): a is ITaggableAdapter => a.capabilities.tags && hasFn(a, 'deleteByTag'),
  isScannable: (a): a is IScannableAdapter =>
    a.capabilities.scan && hasFn(a, 'scan') && hasFn(a, 'deleteByPrefix'),
  isPubSub: (a): a is IPubSubAdapter => a.capabilities.pubSub && hasFn(a, 'publish'),
  isLockCapable: (a): a is ILockAdapter => a.capabilities.locks && hasFn(a, 'acquireLock'),
  isEvictable: (a): a is IEvictableAdapter => a.capabilities.evictable && hasFn(a, 'usage'),
};

/** True when `a` is a composite {@link ITierOrchestrator}. */
export function isTierOrchestrator(a: ICacheAdapter): a is ITierOrchestrator {
  return Array.isArray((a as Partial<ITierOrchestrator>).tiers) && hasFn(a, 'getWithProvenance');
}

/**
 * Flattens a backend into its leaf adapters (orchestrators are expanded recursively).
 * Used for lifecycle metrics, local-eviction fan-out and lock discovery.
 */
export function leafAdapters(backend: ICacheAdapter): ICacheAdapter[] {
  if (!isTierOrchestrator(backend)) return [backend];
  return backend.tiers.flatMap((t) => leafAdapters(t.adapter));
}
