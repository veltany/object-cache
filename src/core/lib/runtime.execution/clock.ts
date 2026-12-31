import {
    EpochMs,
    IClock
} from "./../../../types";

/**
 * Enterprise-grade high-precision system clock implementation.
 *
 * Provides wall-clock timestamps via `Date.now()` and monotonic high-resolution
 * time measurements immune to system clock adjustments or NTP skew via `performance.now()`.
 *
 * @public
 */
export class SystemClock implements IClock {
  /**
   * Returns the current absolute epoch time in milliseconds.
   */
  public now(): EpochMs {
    return Date.now();
  }

  /**
   * Returns a high-resolution monotonic timestamp in milliseconds for measuring elapsed durations.
   */
  public monotonic(): number {
    return typeof performance !== 'undefined' && typeof performance.now === 'function'
      ? performance.now()
      : Date.now();
  }
}
