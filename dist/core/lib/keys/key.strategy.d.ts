import { CacheKey, IKeyStrategy, KeyParts } from "./../../../types";
/**
 * Enterprise-grade production implementation of `IKeyStrategy`.
 *
 * Transforms logical keys, tenants, namespaces, and schema versions into fully-qualified,
 * tenant-isolated, delimiter-safe, bounded {@link CacheKey}s.
 *
 * Format structure: `{appPrefix}:{env}:{namespace}:v{schemaVersion}:{tenantId}:{encodedLogicalKey}`
 *
 * @public
 */
export declare class KeyStrategy implements IKeyStrategy {
    private readonly appPrefix;
    private readonly environment;
    private readonly maxKeyBytes;
    private readonly cryptoHashEnabled;
    /**
     * Creates a new instance of `EnterpriseKeyStrategy`.
     *
     * @param options - Configuration options for application naming, environment, max key length, and hashing.
     */
    constructor(options?: {
        readonly appPrefix?: string;
        readonly environment?: string;
        readonly maxKeyBytes?: number;
        readonly cryptoHashEnabled?: boolean;
    });
    /**
     * Turns `(tenant, namespace, logical key, schemaVersion)` into a physical {@link CacheKey}.
     *
     * Enforces:
     * - Tenant isolation (tenant ID is embedded as a mandatory component).
     * - Delimiter safety (logical keys are percent-encoded or safely transformed to prevent collision attacks).
     * - Length bounds (long keys are hashed or truncated securely while preserving uniqueness).
     *
     * @param parts - The key parts (`namespace`, `schemaVersion`, `logicalKey`, `tenantId`).
     * @returns A strongly-typed branded `CacheKey`.
     * @throws {CacheError} With code `'POLICY_VIOLATION'` or `'VALUE_TOO_LARGE'` if key formatting fails.
     */
    build(parts: KeyParts): CacheKey;
    /**
     * Generates a parseable prefix for namespace-wide operations (such as scans, clears, or metrics scoping).
     *
     * @param namespace - The target cache namespace.
     * @param tenantId - Optional tenant identifier to scope the prefix.
     * @returns The structural key prefix string.
     */
    namespacePrefix(namespace: string, tenantId?: string): string;
    /**
     * Encodes logical keys to ensure delimiter safety (escaping colons and special characters).
     *
     * @internal
     */
    private encodeLogicalKey;
    /**
     * Computes a pseudo-hash for oversized keys to guarantee uniqueness within bounds.
     *
     * @internal
     */
    private computeHash;
}
//# sourceMappingURL=key.strategy.d.ts.map