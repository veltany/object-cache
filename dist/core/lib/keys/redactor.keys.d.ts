import { CacheKey, IKeyRedactor, LogicalKey } from "./../../../types";
/**
 * Enterprise-grade production implementation of `IKeyRedactor`.
 *
 * Ensures keys logged in traces, metrics labels, and error payloads are securely
 * redacted or hashed, preventing sensitive user PII, auth tokens, or internal identifiers
 * from leaking to third-party monitoring vendors or logs.
 *
 * @public
 */
export declare class KeyRedactor implements IKeyRedactor {
    private readonly mode;
    private readonly maskChar;
    /**
     * Creates a new instance of `EnterpriseKeyRedactor`.
     *
     * @param options - Configuration options for redaction mode (`'hash'`, `'mask'`, or `'truncate'`).
     */
    constructor(options?: {
        readonly mode?: 'hash' | 'mask' | 'truncate';
        readonly maskChar?: string;
    });
    /**
     * Redacts a cache key or logical key for safe inclusion in logs, traces, and metrics.
     *
     * @param key - The raw `CacheKey` or `LogicalKey` to redact.
     * @returns A securely redacted string representation.
     */
    redact(key: CacheKey | LogicalKey): string;
    /**
     * Computes a fast non-cryptographic hash for redaction tagging.
     *
     * @internal
     */
    private fastHash;
}
//# sourceMappingURL=redactor.keys.d.ts.map