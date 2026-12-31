import { EpochMs, IClock } from "./../../../types";
/**
 * Enterprise-grade high-precision system clock implementation.
 *
 * Provides wall-clock timestamps via `Date.now()` and monotonic high-resolution
 * time measurements immune to system clock adjustments or NTP skew via `performance.now()`.
 *
 * @public
 */
export declare class SystemClock implements IClock {
    /**
     * Returns the current absolute epoch time in milliseconds.
     */
    now(): EpochMs;
    /**
     * Returns a high-resolution monotonic timestamp in milliseconds for measuring elapsed durations.
     */
    monotonic(): number;
}
//# sourceMappingURL=clock.d.ts.map