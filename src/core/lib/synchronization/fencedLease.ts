import {
    DurationMs,
    EpochMs,
    IFencedLease
} from "./../../../types";
import { CacheError } from "./../error";
export { KeyedMutex } from "./keyedmutex";
export { SingleFlight } from "./singleFlight";


/**
 * Enterprise-grade in-memory Fenced Lease implementation.
 *
 * Provides distributed lock leasing with monotonic fencing tokens and auto-renewal heartbeats.
 *
 * @public
 */
export class FencedLease implements IFencedLease {
  public readonly resource: string;
  public readonly fencingToken: bigint;
  public expiresAt: EpochMs;
  public readonly lost: AbortSignal;

  private readonly abortController = new AbortController();
  private renewTimer?: NodeJS.Timeout;
  private isReleased = false;

  constructor(
    resource: string,
    fencingToken: bigint,
    ttlMs: DurationMs,
    private readonly renewCallback: (ttlMs: DurationMs) => Promise<boolean>
  ) {
    this.resource = resource;
    this.fencingToken = fencingToken;
    this.expiresAt = Date.now() + ttlMs;
    this.lost = this.abortController.signal;

    if (ttlMs > 0) {
      // Auto-renew heartbeat at ttl / 3 interval
      const interval = Math.max(1000, Math.floor(ttlMs / 3));
      this.renewTimer = setInterval(async () => {
        if (this.isReleased || this.abortController.signal.aborted) return;
        try {
          const success = await this.renew(ttlMs);
          if (!success) {
            this.triggerLoss('Lease renewal failed or expired');
          }
        } catch {
          this.triggerLoss('Lease renewal threw an error');
        }
      }, interval);

      if (typeof (this.renewTimer as any).unref === 'function') {
        (this.renewTimer as any).unref();
      }
    }
  }

  public release(): void {
    if (this.isReleased) return;
    this.isReleased = true;
    if (this.renewTimer) {
      clearInterval(this.renewTimer);
      this.renewTimer = undefined;
    }
    if (!this.abortController.signal.aborted) {
      this.abortController.abort(new Error('Lease released explicitly'));
    }
  }

  public async renew(ttlMs: DurationMs): Promise<boolean> {
    if (this.isReleased || this.abortController.signal.aborted) {
      return false;
    }
    const success = await this.renewCallback(ttlMs);
    if (success) {
      this.expiresAt = Date.now() + ttlMs;
    }
    return success;
  }

  private triggerLoss(reason: string): void {
    if (this.isReleased || this.abortController.signal.aborted) return;
    this.isReleased = true;
    if (this.renewTimer) {
      clearInterval(this.renewTimer);
      this.renewTimer = undefined;
    }
    this.abortController.abort(new CacheError(`Lease lost: ${reason}`, "LOCK_TIMEOUT"));
  }
}
