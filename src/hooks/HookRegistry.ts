import { CacheError } from "./../core/lib/error";
import {
    ICacheHook,
    IHookRegistry
} from "./../types";

/**
 * Enterprise-grade Hook Registry implementation.
 *
 * Manages hook registrations across versions and namespaces, ensuring retired
 * hook versions remain available for decoding historical cache entries during rolling updates.
 *
 * @public
 */
export class HookRegistry implements IHookRegistry {
  private readonly registry = new Map<string, Map<number, ICacheHook>>();
  private readonly namespaceHooks = new Map<string, ICacheHook[]>();

  /**
   * Registers a cache hook into the registry.
   *
   * @param hook - The cache hook instance to register.
   */
  public register(hook: ICacheHook): void {
    if (!hook.id || hook.version === undefined) {
      throw new CacheError(
        'Hook registration failed: hook must provide a valid id and version',
        "HOOK_FAILED",
        { retryable: false }
      );
    }

    if (!this.registry.has(hook.id)) {
      this.registry.set(hook.id, new Map());
    }
    this.registry.get(hook.id)!.set(hook.version, hook);
  }

  /**
   * Resolves a specific hook by its ID and version.
   * Keeps retired versions accessible for reading legacy persisted entries.
   *
   * @param id - The unique hook identifier.
   * @param version - The exact hook version required.
   * @returns The resolved {@link ICacheHook}.
   * @throws {CacheError} With code `'HOOK_FAILED'` if the exact version is unregistered.
   */
  public resolve(id: string, version: number): ICacheHook {
    const versionMap = this.registry.get(id);
    if (!versionMap) {
      throw new CacheError(
        `Hook not found for id: '${id}'`,
        "HOOK_FAILED",
        { retryable: false }
      );
    }

    const hook = versionMap.get(version);
    if (!hook) {
      throw new CacheError(
        `Hook version mismatch: hook '${id}' version ${version} is not registered`,
        "HOOK_FAILED",
        { retryable: false }
      );
    }

    return hook;
  }

  /**
   * Returns the active chain of hooks for a given namespace, sorted ascending by `order`.
   *
   * @param namespace - The target cache namespace.
   * @returns An array of active {@link ICacheHook} instances sorted by execution order.
   */
  public activeChain(namespace: string): readonly ICacheHook[] {
    const explicit = this.namespaceHooks.get(namespace);
    if (explicit) {
      return explicit;
    }

    // Collect default global registered hooks (latest version of each hook)
    const defaults: ICacheHook[] = [];
    for (const versionMap of this.registry.values()) {
      // Find the highest version available
      let latestVersion = -1;
      let latestHook: ICacheHook | undefined = undefined;
      for (const [ver, h] of versionMap.entries()) {
        if (ver > latestVersion) {
          latestVersion = ver;
          latestHook = h;
        }
      }
      if (latestHook) {
        defaults.push(latestHook);
      }
    }

    // Sort ascending by order (e.g. compression 100 -> encryption 200 -> HMAC 300)
    return defaults.sort((a, b) => a.order - b.order);
  }
}
