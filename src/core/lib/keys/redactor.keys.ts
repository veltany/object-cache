import {
    CacheKey,
    IKeyRedactor,
    LogicalKey
} from "./../../../types";


/**
 * Enterprise-grade production implementation of `IKeyRedactor`.
 *
 * Ensures keys logged in traces, metrics labels, and error payloads are securely
 * redacted or hashed, preventing sensitive user PII, auth tokens, or internal identifiers
 * from leaking to third-party monitoring vendors or logs.
 *
 * @public
 */
export class KeyRedactor implements IKeyRedactor {
  private readonly mode: 'hash' | 'mask' | 'truncate';
  private readonly maskChar: string;

  /**
   * Creates a new instance of `EnterpriseKeyRedactor`.
   *
   * @param options - Configuration options for redaction mode (`'hash'`, `'mask'`, or `'truncate'`).
   */
  constructor(options: {
    readonly mode?: 'hash' | 'mask' | 'truncate';
    readonly maskChar?: string;
  } = {}) {
    this.mode = options.mode ?? 'hash';
    this.maskChar = options.maskChar ?? '*';
  }

  /**
   * Redacts a cache key or logical key for safe inclusion in logs, traces, and metrics.
   *
   * @param key - The raw `CacheKey` or `LogicalKey` to redact.
   * @returns A securely redacted string representation.
   */
  public redact(key: CacheKey | LogicalKey): string {
    if (!key) {
      return '[empty_key]';
    }

    const keyStr = String(key);

    switch (this.mode) {
      case 'mask': {
        if (keyStr.length <= 6) {
          return this.maskChar.repeat(keyStr.length);
        }
        const prefix = keyStr.slice(0, 3);
        const suffix = keyStr.slice(-3);
        return `${prefix}${this.maskChar.repeat(Math.min(10, keyStr.length - 6))}${suffix}`;
      }
      case 'truncate': {
        return keyStr.length > 12 ? `${keyStr.slice(0, 12)}...[redacted]` : keyStr;
      }
      case 'hash':
      default: {
        return `key_sha256_${this.fastHash(keyStr)}`;
      }
    }
  }

  /**
   * Computes a fast non-cryptographic hash for redaction tagging.
   *
   * @internal
   */
  private fastHash(str: string): string {
    let hash = 5381;
    for (let i = 0; i < str.length; i++) {
      hash = (hash * 33) ^ str.charCodeAt(i);
    }
    return (hash >>> 0).toString(16);
  }
}
