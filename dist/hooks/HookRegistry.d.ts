import { ICacheHook, IHookRegistry } from "./../types";
/**
 * Enterprise-grade Hook Registry implementation.
 *
 * Manages hook registrations across versions and namespaces, ensuring retired
 * hook versions remain available for decoding historical cache entries during rolling updates.
 *
 * @public
 */
export declare class HookRegistry implements IHookRegistry {
    private readonly registry;
    private readonly namespaceHooks;
    /**
     * Registers a cache hook into the registry.
     *
     * @param hook - The cache hook instance to register.
     */
    register(hook: ICacheHook): void;
    /**
     * Resolves a specific hook by its ID and version.
     * Keeps retired versions accessible for reading legacy persisted entries.
     *
     * @param id - The unique hook identifier.
     * @param version - The exact hook version required.
     * @returns The resolved {@link ICacheHook}.
     * @throws {CacheError} With code `'HOOK_FAILED'` if the exact version is unregistered.
     */
    resolve(id: string, version: number): ICacheHook;
    /**
     * Returns the active chain of hooks for a given namespace, sorted ascending by `order`.
     *
     * @param namespace - The target cache namespace.
     * @returns An array of active {@link ICacheHook} instances sorted by execution order.
     */
    activeChain(namespace: string): readonly ICacheHook[];
}
//# sourceMappingURL=HookRegistry.d.ts.map