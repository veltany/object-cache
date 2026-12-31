import type { Bytes, CacheKey, DataSafetyPolicy, DataSensitivity, EncodedEntry, IHookRegistry, IIntegritySealer, ISerializerRegistry, OperationContext, Tag } from './../../../types';
import type { Instrumentation } from './../telemetry';
/** Version of the envelope layout owned by this engine. Bump on incompatible header changes. */
export declare const ENVELOPE_FORMAT_VERSION = 1;
export interface EncodeInput {
    readonly key: CacheKey;
    readonly namespace: string;
    readonly schemaVersion: number;
    readonly serializerId: string;
    readonly sensitivity: DataSensitivity;
    readonly kind: 'value' | 'negative';
    /** Already schema-validated value (ignored for `negative`). */
    readonly value?: unknown;
    /** Pre-serialized bytes (skips serialization; lets callers reuse one serialization). */
    readonly serialized?: Bytes;
    readonly createdAt: number;
    readonly expiresAt: number;
    readonly staleAt?: number;
    readonly tags: readonly Tag[];
    readonly generation: number;
    readonly tagEpochs?: Readonly<Record<string, number>>;
    readonly cost?: number;
    readonly maxValueBytes: number;
    readonly ctx: OperationContext;
}
export interface Encoded {
    readonly entry: EncodedEntry;
    /** Serializer output BEFORE hooks (used to hand independent copies to coalesced followers). */
    readonly serialized: Bytes;
}
export interface CodecDeps {
    readonly serializers: ISerializerRegistry;
    readonly hooks: IHookRegistry;
    readonly integrity: IIntegritySealer;
    readonly safety: DataSafetyPolicy;
    readonly obs: Instrumentation;
}
/**
 * The byte pipeline, isolated from cache orchestration so it can be tested (and fuzzed) alone.
 *
 * ```text
 * encode:  value → serialize → size check → hooks (asc order) → header → seal
 * decode:  verify seal → hooks (REVERSE of the header's recorded chain) → deserialize
 * ```
 * `decode` returns an unvalidated `unknown`; schema validation/migration is the caller's job.
 */
export declare class EntryCodec {
    private readonly d;
    constructor(d: CodecDeps);
    /** Serializes `value`, mapping failures to `SERIALIZATION_FAILED`. */
    serialize(value: unknown, serializerId: string, ctx: OperationContext): Promise<Bytes>;
    /** Deserializes bytes, mapping failures to `SERIALIZATION_FAILED`. */
    deserialize(bytes: Bytes, serializerId: string, ctx: OperationContext): Promise<unknown>;
    encode(i: EncodeInput): Promise<Encoded>;
    /**
     * Verifies and reverses an entry. Throws `INTEGRITY_VIOLATION`, `HOOK_FAILED` or
     * `SERIALIZATION_FAILED`; callers decide whether that means "poison" (see TypedCache).
     */
    decode(entry: EncodedEntry, key: CacheKey, namespace: string, ctx: OperationContext): Promise<unknown>;
    /** Rewrites expiry fields and re-seals (payload untouched). Used by `touch`. */
    reseal(entry: EncodedEntry, key: CacheKey, patch: {
        readonly expiresAt: number;
        readonly staleAt?: number;
    }): Promise<EncodedEntry>;
    private seal;
    private verifySeal;
    /** Data-safety policy: sensitive data must never be stored without its mandatory transforms. */
    private assertRequiredHooks;
    private violation;
    private wrap;
}
//# sourceMappingURL=index.d.ts.map