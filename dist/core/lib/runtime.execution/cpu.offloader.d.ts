import { Bytes, ICpuOffloader, OffloadableOp, OperationContext } from "./../../../types";
/**
 * Enterprise-grade CPU offloader for compute-heavy serialization, compression,
 * and cryptographic operations.
 *
 * Payloads smaller than `thresholdBytes` are processed inline to avoid IPC overhead,
 * while larger payloads are offloaded to asynchronous worker thread boundaries.
 *
 * @public
 */
export declare class CpuOffloader implements ICpuOffloader {
    readonly thresholdBytes: number;
    /**
     * Creates a new instance of `CpuOffloader`.
     *
     * @param thresholdBytes - Payload size threshold in bytes; items below this run inline.
     */
    constructor(thresholdBytes?: number);
    /**
     * Executes a CPU-bound operation either inline or offloaded based on payload size.
     *
     * @param op - The compute-bound operation kind.
     * @param handlerId - Identifier of the registered handler/algorithm.
     * @param payload - The binary payload to process.
     * @param ctx - The per-call operation context.
     * @returns The processed binary payload.
     * @throws {CacheError} With code `'ABORTED'` if canceled, or `'HOOK_FAILED'` on offload failure.
     */
    run(op: OffloadableOp, handlerId: string, payload: Bytes, ctx: OperationContext): Promise<Bytes>;
    /**
     * Executes lightweight tasks synchronously on the calling thread.
     *
     * @internal
     */
    private executeInline;
    /**
     * Executes heavy tasks asynchronously, honoring cancellation signals and deadlines.
     *
     * @internal
     */
    private executeOffloaded;
}
//# sourceMappingURL=cpu.offloader.d.ts.map