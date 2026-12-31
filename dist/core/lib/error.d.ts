import { CacheErrorCode, CacheError as ICacheError } from './../../types';
/**
 * Enterprise-grade, production-ready cache error implementation.
 *
 * `CacheError` is thrown across all public boundaries of the enterprise object
 * cache engine. It encapsulates stable machine-readable error codes, retry hints,
 * circuit-breaker failure attribution, and diagnostics metadata (such as redacted
 * keys, tier IDs, and underlying causes) while preventing raw exceptions and sensitive
 * data leaks.
 *
 * @public
 */
export declare class CacheError extends Error implements ICacheError {
    /**
     * The stable, machine-readable error code classifying the failure.
     */
    readonly code: CacheErrorCode;
    /**
     * Indicates whether retrying the exact same operation may succeed.
     * Drives intelligent retry policies (`IRetryPolicy`).
     */
    readonly retryable: boolean;
    /**
     * Indicates whether this error should count against circuit breaker failure rates.
     * Client-initiated cancellations, aborts, and input validation issues never trip breakers.
     */
    readonly countsAsFailure: boolean;
    /**
     * The identifier of the cache tier where the failure occurred, if applicable.
     */
    readonly tier?: string;
    /**
     * The unique identifier of the adapter or backend storage node responsible for the error.
     */
    readonly adapterId?: string;
    /**
     * A securely redacted version of the physical or logical key associated with the operation,
     * safe for inclusion in centralized logs, metrics labels, and third-party telemetry.
     */
    readonly redactedKey?: string;
    /**
     * The underlying native exception, driver fault, or upstream error that triggered
     * this failure, preserved for deep diagnostics without exposing unhandled traces.
     */
    readonly cause?: unknown;
    /**
     * Creates a new instance of an enterprise `CacheError`.
     *
     * @param message - Human-readable description of the error for local debugging.
     * @param code - Stable machine-readable error code (`CacheErrorCode`).
     * @param options - Configuration options controlling retryability, breaker counters, and metadata.
     */
    constructor(message: string, code: CacheErrorCode, options?: {
        readonly retryable?: boolean;
        readonly countsAsFailure?: boolean;
        readonly tier?: string;
        readonly adapterId?: string;
        readonly redactedKey?: string;
        readonly cause?: unknown;
    });
    /**
     * Determines default retryability based on the machine-readable error code.
     * Transient infrastructure errors default to retryable; deterministic failures do not.
     *
     * @param code - The error code to evaluate.
     * @returns True if the error code implies a transient issue.
     * @internal
     */
    private static isDefaultRetryable;
    /**
     * Determines whether an error code should trip circuit breakers by default.
     * Client-side cancellations, timeouts, and data corruption/validation failures
     * do not indicate backend infrastructure outages.
     *
     * @param code - The error code to evaluate.
     * @returns True if the error indicates a backend health issue.
     * @internal
     */
    private static isDefaultCountsAsFailure;
    /**
     * Factory helper to cleanly wrap arbitrary unknown operational faults into a standardized `CacheError`.
     *
     * @param error - The raw caught exception or error value.
     * @param defaultCode - Fallback error code if the caught error is not a `CacheError`.
     * @param context - Optional metadata overrides (adapter ID, tier, redacted key).
     * @returns A strongly typed, enterprise-safe `CacheError`.
     */
    static from(error: unknown, defaultCode?: CacheErrorCode, context?: {
        readonly tier?: string;
        readonly adapterId?: string;
        readonly redactedKey?: string;
    }): CacheError;
}
//# sourceMappingURL=error.d.ts.map