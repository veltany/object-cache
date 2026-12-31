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
export class CacheError extends Error {
    /**
     * The stable, machine-readable error code classifying the failure.
     */
    code;
    /**
     * Indicates whether retrying the exact same operation may succeed.
     * Drives intelligent retry policies (`IRetryPolicy`).
     */
    retryable;
    /**
     * Indicates whether this error should count against circuit breaker failure rates.
     * Client-initiated cancellations, aborts, and input validation issues never trip breakers.
     */
    countsAsFailure;
    /**
     * The identifier of the cache tier where the failure occurred, if applicable.
     */
    tier;
    /**
     * The unique identifier of the adapter or backend storage node responsible for the error.
     */
    adapterId;
    /**
     * A securely redacted version of the physical or logical key associated with the operation,
     * safe for inclusion in centralized logs, metrics labels, and third-party telemetry.
     */
    redactedKey;
    /**
     * The underlying native exception, driver fault, or upstream error that triggered
     * this failure, preserved for deep diagnostics without exposing unhandled traces.
     */
    cause;
    /**
     * Creates a new instance of an enterprise `CacheError`.
     *
     * @param message - Human-readable description of the error for local debugging.
     * @param code - Stable machine-readable error code (`CacheErrorCode`).
     * @param options - Configuration options controlling retryability, breaker counters, and metadata.
     */
    constructor(message, code, options = {}) {
        super(message);
        // Restore proper prototype chain for custom Error classes targeting ES5/ES6
        Object.setPrototypeOf(this, new.target.prototype);
        this.name = 'CacheError';
        this.code = code;
        this.retryable = options.retryable ?? CacheError.isDefaultRetryable(code);
        this.countsAsFailure = options.countsAsFailure ?? CacheError.isDefaultCountsAsFailure(code);
        this.tier = options.tier;
        this.adapterId = options.adapterId;
        this.redactedKey = options.redactedKey;
        this.cause = options.cause;
        // Capture clean V8 stack trace excluding constructor invocation noise if available
        if (typeof Error.captureStackTrace === 'function') {
            Error.captureStackTrace(this, this.constructor);
        }
    }
    /**
     * Determines default retryability based on the machine-readable error code.
     * Transient infrastructure errors default to retryable; deterministic failures do not.
     *
     * @param code - The error code to evaluate.
     * @returns True if the error code implies a transient issue.
     * @internal
     */
    static isDefaultRetryable(code) {
        switch (code) {
            case 'ADAPTER_UNAVAILABLE':
            case 'ADAPTER_TIMEOUT':
            case 'DEADLINE_EXCEEDED':
            case 'LOCK_TIMEOUT':
            case 'FETCH_FAILED':
            case 'CAS_CONFLICT':
                return true;
            case 'CIRCUIT_OPEN':
            case 'BULKHEAD_REJECTED':
            case 'ABORTED':
            case 'SERIALIZATION_FAILED':
            case 'SCHEMA_VALIDATION_FAILED':
            case 'INTEGRITY_VIOLATION':
            case 'HOOK_FAILED':
            case 'VALUE_TOO_LARGE':
            case 'POLICY_VIOLATION':
            case 'ENGINE_NOT_READY':
            case 'UNSUPPORTED_CAPABILITY':
            default:
                return false;
        }
    }
    /**
     * Determines whether an error code should trip circuit breakers by default.
     * Client-side cancellations, timeouts, and data corruption/validation failures
     * do not indicate backend infrastructure outages.
     *
     * @param code - The error code to evaluate.
     * @returns True if the error indicates a backend health issue.
     * @internal
     */
    static isDefaultCountsAsFailure(code) {
        switch (code) {
            case 'ADAPTER_UNAVAILABLE':
            case 'ADAPTER_TIMEOUT':
            case 'FETCH_FAILED':
            case 'ENGINE_NOT_READY':
                return true;
            case 'CIRCUIT_OPEN':
            case 'BULKHEAD_REJECTED':
            case 'ABORTED':
            case 'DEADLINE_EXCEEDED':
            case 'SERIALIZATION_FAILED':
            case 'SCHEMA_VALIDATION_FAILED':
            case 'INTEGRITY_VIOLATION':
            case 'HOOK_FAILED':
            case 'VALUE_TOO_LARGE':
            case 'POLICY_VIOLATION':
            case 'LOCK_TIMEOUT':
            case 'CAS_CONFLICT':
            case 'UNSUPPORTED_CAPABILITY':
            default:
                return false;
        }
    }
    /**
     * Factory helper to cleanly wrap arbitrary unknown operational faults into a standardized `CacheError`.
     *
     * @param error - The raw caught exception or error value.
     * @param defaultCode - Fallback error code if the caught error is not a `CacheError`.
     * @param context - Optional metadata overrides (adapter ID, tier, redacted key).
     * @returns A strongly typed, enterprise-safe `CacheError`.
     */
    static from(error, defaultCode = 'ADAPTER_UNAVAILABLE', context) {
        if (error instanceof CacheError) {
            // If context properties are supplied, return an enriched derivation
            if (context?.tier || context?.adapterId || context?.redactedKey) {
                return new CacheError(error.message, error.code, {
                    retryable: error.retryable,
                    countsAsFailure: error.countsAsFailure,
                    tier: context.tier ?? error.tier,
                    adapterId: context.adapterId ?? error.adapterId,
                    redactedKey: context.redactedKey ?? error.redactedKey,
                    cause: error.cause ?? error
                });
            }
            return error;
        }
        const message = error instanceof Error ? error.message : String(error);
        return new CacheError(message, defaultCode, {
            tier: context?.tier,
            adapterId: context?.adapterId,
            redactedKey: context?.redactedKey,
            cause: error
        });
    }
}
