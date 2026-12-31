import type { CacheScopeGrant, CacheScopePolicy, NamespaceHost } from './../../types';
/**
 * Creates a restricted, revocable view of the engine for one module/service.
 *
 * Guarantees:
 * - **Isolation**: every namespace is physically `<scope>.<name>`; a module cannot address (read, clear,
 *   shadow or invalidate) another module's data, and `origin` names are scoped so breakers are not shared.
 * - **No engine access**: only {@link CacheNamespaceFactory} escapes; handles are sealed facades.
 * - **Governed**: sensitivity floor, TTL/value-size caps, namespace quota, optional rate limit; serializers,
 *   hooks and backends only from the policy's allow-lists (backends by name).
 * - **Revocable**: `grant.revoke()` kills the factory and all handles at once.
 * - **Domain-owned schemas**: modules bring their own `ISchema` (or none).
 *
 * Observability comes for free: engine metrics/events are labelled with the physical namespace, i.e. per module.
 *
 * Trust boundary: this is in-process capability security. It only holds if untrusted code cannot obtain
 * the engine another way (an exported singleton, `globalThis`, `require` of your composition module).
 * For hostile code, put the cache behind a process/network boundary instead.
 *
 * @example
 * ```ts
 * // composition root
 * const billing = createCacheScope(engine, 'billing', {
 *   maxTtlMs: 3_600_000, minSensitivity: 'confidential', allowedHooks: ['aes-gcm'], maxOpsPerSecond: 2_000,
 * });
 * initBilling(billing.cache);        // only the factory crosses the boundary
 * // later: billing.revoke();
 *
 * // inside the billing module
 * const invoices = cache.namespace<Invoice>({ name: 'invoices', schemaVersion: 1, schema: invoiceSchema, hooks: ['aes-gcm'] });
 * ```
 */
export declare function createCacheScope(host: NamespaceHost, scopeId: string, policy?: CacheScopePolicy): CacheScopeGrant;
//# sourceMappingURL=scoped-cache.d.ts.map