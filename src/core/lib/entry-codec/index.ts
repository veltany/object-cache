import type {
    Bytes,
    CacheKey,
    DataSafetyPolicy,
    DataSensitivity,
    EncodedEntry,
    EntryHeader,
    HookChainEntry,
    HookContext,
    IHookRegistry,
    IIntegritySealer,
    ISerializerRegistry,
    IntegritySeal,
    OperationContext,
    Tag,
} from './../../../types';
import { CacheError } from './../error';
import type { Instrumentation } from './../telemetry';
import { canonicalJson } from './../utils';

/** Version of the envelope layout owned by this engine. Bump on incompatible header changes. */
export const ENVELOPE_FORMAT_VERSION = 1;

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

const EMPTY: Bytes = new Uint8Array(0);

function headerBytes(header: Omit<EntryHeader, 'integrity'> | EntryHeader): Bytes {
  const { integrity: _ignored, ...rest } = header as EntryHeader;
  return new TextEncoder().encode(canonicalJson(rest));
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
export class EntryCodec {
  constructor(private readonly d: CodecDeps) {}

  /** Serializes `value`, mapping failures to `SERIALIZATION_FAILED`. */
  public async serialize(value: unknown, serializerId: string, ctx: OperationContext): Promise<Bytes> {
    try {
      return await this.d.serializers.get(serializerId).serialize(value, ctx);
    } catch (e) {
      throw this.wrap(e, 'SERIALIZATION_FAILED', 'Serialization failed');
    }
  }

  /** Deserializes bytes, mapping failures to `SERIALIZATION_FAILED`. */
  public async deserialize(bytes: Bytes, serializerId: string, ctx: OperationContext): Promise<unknown> {
    try {
      return await this.d.serializers.get(serializerId).deserialize(bytes, ctx);
    } catch (e) {
      throw this.wrap(e, 'SERIALIZATION_FAILED', 'Deserialization failed');
    }
  }

  public async encode(i: EncodeInput): Promise<Encoded> {
    const negative = i.kind === 'negative';
    const serialized = negative ? EMPTY : (i.serialized ?? (await this.serialize(i.value, i.serializerId, i.ctx)));
    if (serialized.byteLength > i.maxValueBytes) {
      throw new CacheError(
        `Serialized value (${serialized.byteLength} B) exceeds limit (${i.maxValueBytes} B)`,
        'VALUE_TOO_LARGE',
        { retryable: false },
      );
    }

    // Known header fields exposed to hooks (hookChain/cost/integrity don't exist yet).
    const known: Readonly<Partial<EntryHeader>> = {
      schemaVersion: i.schemaVersion,
      serializerId: i.serializerId,
      createdAt: i.createdAt,
      expiresAt: i.expiresAt,
      ...(i.staleAt !== undefined ? { staleAt: i.staleAt } : {}),
      tags: i.tags,
      generation: i.generation,
      kind: i.kind,
      sensitivity: i.sensitivity,
    };

    let payload = serialized;
    const chain: HookChainEntry[] = [];
    if (!negative) {
      for (const hook of this.d.hooks.activeChain(i.namespace)) {
        const hctx: HookContext = {
          op: i.ctx,
          key: i.key,
          namespace: i.namespace,
          sensitivity: i.sensitivity,
          header: known,
        };
        try {
          if (hook.appliesTo && !hook.appliesTo(hctx, payload)) continue;
          const res = await hook.onWrite(payload, hctx);
          payload = res.payload;
          chain.push({
            hookId: hook.id,
            hookVersion: hook.version,
            ...(res.params ? { params: res.params } : {}),
          });
        } catch (e) {
          const err = this.wrap(e, 'HOOK_FAILED', `Hook "${hook.id}" failed on write`);
          this.d.obs.hookError(hook.id, err);
          if (hook.failurePolicy === 'fail-closed') throw err;
          // 'bypass': store without this transform (nothing recorded in the chain).
        }
      }
      this.assertRequiredHooks(i.sensitivity, chain);
    }

    const body: Omit<EntryHeader, 'integrity'> = {
      formatVersion: ENVELOPE_FORMAT_VERSION,
      schemaVersion: i.schemaVersion,
      serializerId: i.serializerId,
      hookChain: chain,
      createdAt: i.createdAt,
      expiresAt: i.expiresAt,
      ...(i.staleAt !== undefined ? { staleAt: i.staleAt } : {}),
      tags: i.tags,
      generation: i.generation,
      ...(i.tagEpochs ? { tagEpochs: i.tagEpochs } : {}),
      kind: i.kind,
      cost: i.cost ?? payload.byteLength,
      sensitivity: i.sensitivity,
    };
    const integrity = await this.seal(i.key, body, payload);
    return { entry: { header: { ...body, integrity }, payload }, serialized };
  }

  /**
   * Verifies and reverses an entry. Throws `INTEGRITY_VIOLATION`, `HOOK_FAILED` or
   * `SERIALIZATION_FAILED`; callers decide whether that means "poison" (see TypedCache).
   */
  public async decode(entry: EncodedEntry, key: CacheKey, namespace: string, ctx: OperationContext): Promise<unknown> {
    const h = entry.header;
    if (h.formatVersion !== ENVELOPE_FORMAT_VERSION) {
      throw new CacheError(`Unsupported envelope version ${h.formatVersion}`, 'SERIALIZATION_FAILED', { retryable: false });
    }
    await this.verifySeal(entry, key);

    let payload = entry.payload;
    for (let n = h.hookChain.length - 1; n >= 0; n--) {
      const link = h.hookChain[n]!;
      try {
        const hook = this.d.hooks.resolve(link.hookId, link.hookVersion);
        payload = await hook.onRead(payload, {
          op: ctx,
          key,
          namespace,
          sensitivity: h.sensitivity,
          header: h,
          ...(link.params ? { recordedParams: link.params } : {}),
        });
      } catch (e) {
        const err = this.wrap(e, 'HOOK_FAILED', `Hook "${link.hookId}" failed on read`);
        this.d.obs.hookError(link.hookId, err);
        throw err;
      }
    }
    return this.deserialize(payload, h.serializerId, ctx);
  }

  /** Rewrites expiry fields and re-seals (payload untouched). Used by `touch`. */
  public async reseal(
    entry: EncodedEntry,
    key: CacheKey,
    patch: { readonly expiresAt: number; readonly staleAt?: number },
  ): Promise<EncodedEntry> {
    const { integrity: _old, staleAt: _oldStale, ...rest } = entry.header;
    const body: Omit<EntryHeader, 'integrity'> = {
      ...rest,
      expiresAt: patch.expiresAt,
      ...(patch.staleAt !== undefined ? { staleAt: patch.staleAt } : {}),
    };
    const integrity = await this.seal(key, body, entry.payload);
    return { header: { ...body, integrity }, payload: entry.payload };
  }

  // ── internals ─────────────────────────────────────────────────────────────

  private async seal(key: CacheKey, header: Omit<EntryHeader, 'integrity'>, payload: Bytes): Promise<IntegritySeal> {
    const sealer = this.d.integrity;
    const digest = await sealer.seal({ key, headerBytes: headerBytes(header), payload });
    return { algorithm: sealer.algorithm, digest, ...(sealer.keyId ? { keyId: sealer.keyId } : {}) };
  }

  private async verifySeal(entry: EncodedEntry, key: CacheKey): Promise<void> {
    const seal = entry.header.integrity;
    if (!seal) {
      if (this.d.safety.requireIntegrity) throw this.violation('missing integrity seal');
      return;
    }
    const ok =
      seal.algorithm === this.d.integrity.algorithm &&
      (await this.d.integrity.verify({ key, headerBytes: headerBytes(entry.header), payload: entry.payload }, seal));
    if (!ok) throw this.violation('integrity seal mismatch');
  }

  /** Data-safety policy: sensitive data must never be stored without its mandatory transforms. */
  private assertRequiredHooks(sensitivity: DataSensitivity, chain: readonly HookChainEntry[]): void {
    const required = this.d.safety.requiredHooksBySensitivity[sensitivity] ?? [];
    const missing = required.filter((id) => !chain.some((c) => c.hookId === id));
    if (missing.length > 0) {
      throw new CacheError(
        `Refusing to store ${sensitivity} data: required hook(s) not applied: ${missing.join(', ')}`,
        'POLICY_VIOLATION',
        { retryable: false },
      );
    }
  }

  private violation(reason: string): CacheError {
    return new CacheError(`Integrity violation: ${reason}`, 'INTEGRITY_VIOLATION', { retryable: false });
  }

  private wrap(e: unknown, code: 'SERIALIZATION_FAILED' | 'HOOK_FAILED', message: string): CacheError {
    if (e instanceof CacheError) return e;
    const detail = e instanceof Error ? e.message : String(e);
    return new CacheError(`${message}: ${detail}`, code, { retryable: false, cause: e });
  }
}
