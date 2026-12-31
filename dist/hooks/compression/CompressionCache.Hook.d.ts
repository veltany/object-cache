import { Bytes, HookContext, HookWriteResult, ICacheHook, ICpuOffloader } from "./../../types";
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
export declare class CompressionCacheHook implements ICacheHook {
    readonly id = "lz-compression";
    readonly version = 1;
    readonly order = 100;
    readonly failurePolicy: 'fail-closed' | 'bypass';
    readonly cost: 'light' | 'cpu-heavy';
    private readonly minBytesThreshold;
    private readonly cpuOffloader?;
    /**
     * Creates a new instance of `CompressionCacheHook`.
     *
     * @param options - Configuration options for size thresholds and CPU offloading.
     */
    constructor(options?: {
        readonly minBytesThreshold?: number;
        readonly cpuOffloader?: ICpuOffloader;
    });
    /**
     * Determines whether compression should be applied based on payload size and sensitivity.
     */
    appliesTo(ctx: HookContext, payload: Bytes): boolean;
    /**
     * Compresses the binary payload on write.
     *
     * @param payload - The serialized binary bytes.
     * @param ctx - The hook execution context.
     * @returns The compressed payload and recorded parameters for decoding.
     */
    onWrite(payload: Bytes, ctx: HookContext): Promise<HookWriteResult>;
    /**
     * Decompresses the binary payload on read (strict mirror of write, executed in descending order).
     *
     * @param payload - The compressed binary payload retrieved from the adapter.
     * @param ctx - The hook execution context containing recorded parameters.
     * @returns The restored original uncompressed binary payload.
     */
    onRead(payload: Bytes, ctx: HookContext): Promise<Bytes>;
    /**
     * Compression simulation algorithm (replace with `zlib` or streaming compression in production).
     *
     * @internal
     */
    private simulateCompression;
    /**
     * Decompression simulation algorithm (replace with `zlib` or streaming decompression in production).
     *
     * @internal
     */
    private simulateDecompression;
}
//# sourceMappingURL=CompressionCache.Hook.d.ts.map