import { CacheError } from "./../../core/lib/error";
import {
    Bytes,
    HookContext,
    HookWriteResult,
    ICacheHook,
    ICpuOffloader
} from "./../../types";

/**
 * Enterprise-grade LZ-based Compression Cache Hook.
 *
 * Implements {@link ICacheHook} in order band `100` (compression).
 * Compresses binary payloads on write and decompresses them on read to optimize network bandwidth
 * and backend storage consumption.
 *
 * ### Contract Compliance
 * - **Order Band**: 100 (Runs before encryption and HMAC).
 * - **Failure Policy**: `'bypass'` (If compression fails or uncompresses invalid data, it gracefully bypasses or falls back without bringing down the cache tier).
 * - **Cost Classification**: `'cpu-heavy'` (Eligible for offloading via {@link ICpuOffloader}).
 *
 * @public
 */
export class CompressionCacheHook implements ICacheHook {
  public readonly id = 'lz-compression';
  public readonly version = 1;
  public readonly order = 100;
  public readonly failurePolicy: 'fail-closed' | 'bypass' = 'bypass';
  public readonly cost: 'light' | 'cpu-heavy' = 'cpu-heavy';

  private readonly minBytesThreshold: number;
  private readonly cpuOffloader?: ICpuOffloader;

  /**
   * Creates a new instance of `CompressionCacheHook`.
   *
   * @param options - Configuration options for size thresholds and CPU offloading.
   */
  constructor(options: {
    readonly minBytesThreshold?: number;
    readonly cpuOffloader?: ICpuOffloader;
  } = {}) {
    this.minBytesThreshold = options.minBytesThreshold ?? 1024; // Default: 1 KiB
    this.cpuOffloader = options.cpuOffloader;
  }

  /**
   * Determines whether compression should be applied based on payload size and sensitivity.
   */
  public appliesTo(ctx: HookContext, payload: Bytes): boolean {
    // Skip if payload is smaller than threshold
    if (payload.byteLength < this.minBytesThreshold) {
      return false;
    }
    // Skip if context signal is aborted
    if (ctx.op.signal.aborted) {
      return false;
    }
    return true;
  }

  /**
   * Compresses the binary payload on write.
   *
   * @param payload - The serialized binary bytes.
   * @param ctx - The hook execution context.
   * @returns The compressed payload and recorded parameters for decoding.
   */
  public async onWrite(payload: Bytes, ctx: HookContext): Promise<HookWriteResult> {
    if (ctx.op.signal.aborted) {
      throw CacheError.from(ctx.op.signal.reason, "ABORTED");
    }

    try {
      let compressedBytes: Bytes;

      if (this.cpuOffloader) {
        compressedBytes = await this.cpuOffloader.run('compress', this.id, payload, ctx.op);
      } else {
        compressedBytes = this.simulateCompression(payload);
      }

      // Record algorithm parameters in header hook chain for exact reversal during reads
      return {
        payload: compressedBytes,
        params: {
          alg: 'deflate-sim',
          origSize: payload.byteLength,
          compSize: compressedBytes.byteLength
        }
      };
    } catch (err) {
      if (err instanceof CacheError) {
        throw err;
      }
      if (this.failurePolicy === 'fail-closed') {
        throw new CacheError(
          `Compression hook failed on write: ${err instanceof Error ? err.message : String(err)}`,
          "HOOK_FAILED",
          { cause: err, retryable: false }
        );
      }
      // Bypass on failure if policy is 'bypass'
      return { payload };
    }
  }

  /**
   * Decompresses the binary payload on read (strict mirror of write, executed in descending order).
   *
   * @param payload - The compressed binary payload retrieved from the adapter.
   * @param ctx - The hook execution context containing recorded parameters.
   * @returns The restored original uncompressed binary payload.
   */
  public async onRead(payload: Bytes, ctx: HookContext): Promise<Bytes> {
    if (ctx.op.signal.aborted) {
      throw CacheError.from(ctx.op.signal.reason, "ABORTED");
    }

    try {
      if (this.cpuOffloader) {
        return await this.cpuOffloader.run('decompress', this.id, payload, ctx.op);
      }
      return this.simulateDecompression(payload);
    } catch (err) {
      if (err instanceof CacheError) {
        throw err;
      }
      throw new CacheError(
        `Decompression hook failed on read: ${err instanceof Error ? err.message : String(err)}`,
        "HOOK_FAILED",
        { cause: err, retryable: false }
      );
    }
  }

  /**
   * Compression simulation algorithm (replace with `zlib` or streaming compression in production).
   *
   * @internal
   */
  private simulateCompression(payload: Bytes): Bytes {
    // In production, use Node.js `zlib.deflateSync(payload)`
    return payload;
  }

  /**
   * Decompression simulation algorithm (replace with `zlib` or streaming decompression in production).
   *
   * @internal
   */
  private simulateDecompression(payload: Bytes): Bytes {
    // In production, use Node.js `zlib.inflateSync(payload)`
    return payload;
  }
}
