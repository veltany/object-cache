import { Bytes, ISerializer, OperationContext } from "./../../../types";
/**
 * Enterprise-grade JSON serializer with strict type safety and zero silent data loss.
 *
 * Unlike native `JSON.stringify`, which silently drops `undefined`, functions, and symbols,
 * or throws on `BigInt` and circular references mid-stream, this serializer pre-validates
 * the object graph and actively rejects unsupported or unsafe types by throwing a
 * structured {@link CacheError} with code `'SERIALIZATION_FAILED'`.
 *
 * @public
 */
export declare class EnterpriseJsonSerializer implements ISerializer {
    readonly id: string;
    readonly contentType: string;
    private readonly textEncoder;
    private readonly textDecoder;
    /**
     * Creates a new instance of `EnterpriseJsonSerializer`.
     *
     * @param id - Unique stable identifier for the serializer (default: `'json'`).
     */
    constructor(id?: string);
    /**
     * Serializes an arbitrary JavaScript value into raw binary bytes (`Uint8Array`).
     *
     * Enforces strict compliance:
     * - Checks operation context cancellation signals.
     * - Detects circular references.
     * - Rejects unsupported types (`BigInt`, functions, symbols) explicitly.
     *
     * @param value - The value to serialize.
     * @param ctx - The per-call operation context.
     * @returns The serialized binary payload as a `Uint8Array`.
     * @throws {CacheError} With code `'ABORTED'` if canceled, or `'SERIALIZATION_FAILED'` on type violations.
     */
    serialize(value: unknown, ctx: OperationContext): Bytes;
    /**
     * Deserializes raw binary bytes back into a strongly typed runtime value.
     *
     * @param bytes - The raw binary payload.
     * @param ctx - The per-call operation context.
     * @returns The deserialized runtime value.
     * @throws {CacheError} With code `'ABORTED'` if canceled, or `'SERIALIZATION_FAILED'` on syntax or parsing errors.
     */
    deserialize(bytes: Bytes, ctx: OperationContext): unknown;
    /**
     * Recursively inspects the value graph to prevent circular references and reject
     * types that would cause silent data corruption or unhandled runtime faults.
     *
     * @internal
     */
    private validateSerializable;
}
//# sourceMappingURL=json.serialize.d.ts.map