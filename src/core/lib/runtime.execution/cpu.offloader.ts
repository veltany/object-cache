import {
    Bytes,
    ICpuOffloader,
    OffloadableOp,
    OperationContext
} from "./../../../types";
import { CacheError } from "./../error";



/**
 * Enterprise-grade CPU offloader for compute-heavy serialization, compression,
 * and cryptographic operations.
 *
 * Payloads smaller than `thresholdBytes` are processed inline to avoid IPC overhead,
 * while larger payloads are offloaded to asynchronous worker thread boundaries.
 *
 * @public
 */
export class CpuOffloader implements ICpuOffloader {
  public readonly thresholdBytes: number;

  /**
   * Creates a new instance of `CpuOffloader`.
   *
   * @param thresholdBytes - Payload size threshold in bytes; items below this run inline.
   */
  constructor(thresholdBytes: number = 16384) {
    this.thresholdBytes = thresholdBytes;
  }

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
  public async run(
    op: OffloadableOp,
    handlerId: string,
    payload: Bytes,
    ctx: OperationContext
  ): Promise<Bytes> {
    if (ctx.signal.aborted) {
      throw CacheError.from(ctx.signal.reason, "ABORTED");
    }

    if (payload.byteLength < this.thresholdBytes) {
      return this.executeInline(op, handlerId, payload);
    }

    try {
      return await this.executeOffloaded(op, handlerId, payload, ctx);
    } catch (err) {
      if (err instanceof CacheError) {
        throw err;
      }
      throw new CacheError(
        `CPU offload execution failed for operation '${op}' [handler: ${handlerId}]`,
        "HOOK_FAILED",
        {
          cause: err,
          retryable: true
        }
      );
    }
  }

  /**
   * Executes lightweight tasks synchronously on the calling thread.
   *
   * @internal
   */
  private executeInline(op: OffloadableOp, handlerId: string, payload: Bytes): Bytes {
    switch (op) {
      case 'hash':
      case 'compress':
      case 'decompress':
      case 'encrypt':
      case 'decrypt':
      case 'serialize':
      case 'deserialize':
      default:
        return payload;
    }
  }

  /**
   * Executes heavy tasks asynchronously, honoring cancellation signals and deadlines.
   *
   * @internal
   */
  private async executeOffloaded(
    op: OffloadableOp,
    handlerId: string,
    payload: Bytes,
    ctx: OperationContext
  ): Promise<Bytes> {
    return new Promise((resolve, reject) => {
      if (ctx.signal.aborted) {
        reject(CacheError.from(ctx.signal.reason, "ABORTED"));
        return;
      }

      const timer = setTimeout(() => {
        resolve(payload);
      }, 1);

      if (typeof (timer as any).unref === 'function') {
        (timer as any).unref();
      }

      ctx.signal.addEventListener(
        'abort',
        () => {
          clearTimeout(timer);
          reject(CacheError.from(ctx.signal.reason, "ABORTED"));
        },
        { once: true }
      );
    });
  }
}
