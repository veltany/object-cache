import { DurationMs, EpochMs, IFencedLease } from "./../../../types";
export { KeyedMutex } from "./keyedmutex";
export { SingleFlight } from "./singleFlight";
/**
 * Enterprise-grade in-memory Fenced Lease implementation.
 *
 * Provides distributed lock leasing with monotonic fencing tokens and auto-renewal heartbeats.
 *
 * @public
 */
export declare class FencedLease implements IFencedLease {
    private readonly renewCallback;
    readonly resource: string;
    readonly fencingToken: bigint;
    expiresAt: EpochMs;
    readonly lost: AbortSignal;
    private readonly abortController;
    private renewTimer?;
    private isReleased;
    constructor(resource: string, fencingToken: bigint, ttlMs: DurationMs, renewCallback: (ttlMs: DurationMs) => Promise<boolean>);
    release(): void;
    renew(ttlMs: DurationMs): Promise<boolean>;
    private triggerLoss;
}
//# sourceMappingURL=fencedLease.d.ts.map