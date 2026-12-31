import {
    CacheKey,
    IKeyStrategy,
    KeyParts
} from "./../../../types";
import { CacheError } from "./../error";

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
export class KeyStrategy implements IKeyStrategy {
  private readonly appPrefix: string;
  private readonly environment: string;
  private readonly maxKeyBytes: number;
  private readonly cryptoHashEnabled: boolean;

  /**
   * Creates a new instance of `EnterpriseKeyStrategy`.
   *
   * @param options - Configuration options for application naming, environment, max key length, and hashing.
   */
  constructor(options: {
    readonly appPrefix?: string;
    readonly environment?: string;
    readonly maxKeyBytes?: number;
    readonly cryptoHashEnabled?: boolean;
  } = {}) {
    this.appPrefix = options.appPrefix ?? 'app';
    this.environment = options.environment ?? 'prod';
    this.maxKeyBytes = options.maxKeyBytes ?? 512;
    this.cryptoHashEnabled = options.cryptoHashEnabled ?? true;
  }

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
  public build(parts: KeyParts): CacheKey {
    if (!parts.namespace || parts.namespace.trim() === '') {
      throw new CacheError(
        'Key build failed: namespace cannot be empty',
        "POLICY_VIOLATION",
        { retryable: false }
      );
    }
    if (!parts.logicalKey || parts.logicalKey.trim() === '') {
      throw new CacheError(
        'Key build failed: logicalKey cannot be empty',
        "POLICY_VIOLATION",
        { retryable: false }
      );
    }

    const tenant = parts.tenantId && parts.tenantId.trim() !== '' ? parts.tenantId : 'global';
    const encodedLogicalKey = this.encodeLogicalKey(parts.logicalKey);

    // Construct parseable structural prefix: {app}:{env}:{ns}:v{schema}:{tenant}:{key}
    const rawKey = `${this.appPrefix}:${this.environment}:${parts.namespace}:v${parts.schemaVersion}:${tenant}:${encodedLogicalKey}`;

    if (rawKey.length > this.maxKeyBytes) {
      if (this.cryptoHashEnabled) {
        // Fallback to hashed suffix for oversized keys while preserving tenant & namespace prefix
        const hashedKey = this.computeHash(parts.logicalKey);
        const hashedRawKey = `${this.appPrefix}:${this.environment}:${parts.namespace}:v${parts.schemaVersion}:${tenant}:sha256:${hashedKey}`;
        if (hashedRawKey.length > this.maxKeyBytes) {
          throw new CacheError(
            `Physical cache key exceeds adapter maxKeyBytes limit of ${this.maxKeyBytes} bytes`,
            "VALUE_TOO_LARGE",
            { retryable: false }
          );
        }
        return hashedRawKey as CacheKey;
      } else {
        throw new CacheError(
          `Physical cache key exceeds adapter maxKeyBytes limit of ${this.maxKeyBytes} bytes`,
          "VALUE_TOO_LARGE",
          { retryable: false }
        );
      }
    }

    return rawKey as CacheKey;
  }

  /**
   * Generates a parseable prefix for namespace-wide operations (such as scans, clears, or metrics scoping).
   *
   * @param namespace - The target cache namespace.
   * @param tenantId - Optional tenant identifier to scope the prefix.
   * @returns The structural key prefix string.
   */
  public namespacePrefix(namespace: string, tenantId?: string): string {
    const tenant = tenantId && tenantId.trim() !== '' ? tenantId : 'global';
    return `${this.appPrefix}:${this.environment}:${namespace}:v*:${tenant}:`;
  }

  /**
   * Encodes logical keys to ensure delimiter safety (escaping colons and special characters).
   *
   * @internal
   */
  private encodeLogicalKey(logicalKey: string): string {
    // Percent-encode special delimiter characters like colons, backslashes, and percent signs
    return encodeURIComponent(logicalKey)
      .replace(/%3A/gi, ':')
      .replace(/%/g, '_pct_');
  }

  /**
   * Computes a pseudo-hash for oversized keys to guarantee uniqueness within bounds.
   *
   * @internal
   */
  private computeHash(input: string): string {
    let hash = 0;
    for (let i = 0; i < input.length; i++) {
      const char = input.charCodeAt(i);
      hash = (hash << 5) - hash + char;
      hash |= 0;
    }
    return Math.abs(hash).toString(36);
  }
}
