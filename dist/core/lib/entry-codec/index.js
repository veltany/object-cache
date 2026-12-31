import { CacheError } from './../error';
import { canonicalJson } from './../utils';
/** Version of the envelope layout owned by this engine. Bump on incompatible header changes. */
export const ENVELOPE_FORMAT_VERSION = 1;
const EMPTY = new Uint8Array(0);
function headerBytes(header) {
    const { integrity: _ignored, ...rest } = header;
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
    d;
    constructor(d) {
        this.d = d;
    }
    /** Serializes `value`, mapping failures to `SERIALIZATION_FAILED`. */
    async serialize(value, serializerId, ctx) {
        try {
            return await this.d.serializers.get(serializerId).serialize(value, ctx);
        }
        catch (e) {
            throw this.wrap(e, 'SERIALIZATION_FAILED', 'Serialization failed');
        }
    }
    /** Deserializes bytes, mapping failures to `SERIALIZATION_FAILED`. */
    async deserialize(bytes, serializerId, ctx) {
        try {
            return await this.d.serializers.get(serializerId).deserialize(bytes, ctx);
        }
        catch (e) {
            throw this.wrap(e, 'SERIALIZATION_FAILED', 'Deserialization failed');
        }
    }
    async encode(i) {
        const negative = i.kind === 'negative';
        const serialized = negative ? EMPTY : (i.serialized ?? (await this.serialize(i.value, i.serializerId, i.ctx)));
        if (serialized.byteLength > i.maxValueBytes) {
            throw new CacheError(`Serialized value (${serialized.byteLength} B) exceeds limit (${i.maxValueBytes} B)`, 'VALUE_TOO_LARGE', { retryable: false });
        }
        // Known header fields exposed to hooks (hookChain/cost/integrity don't exist yet).
        const known = {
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
        const chain = [];
        if (!negative) {
            for (const hook of this.d.hooks.activeChain(i.namespace)) {
                const hctx = {
                    op: i.ctx,
                    key: i.key,
                    namespace: i.namespace,
                    sensitivity: i.sensitivity,
                    header: known,
                };
                try {
                    if (hook.appliesTo && !hook.appliesTo(hctx, payload))
                        continue;
                    const res = await hook.onWrite(payload, hctx);
                    payload = res.payload;
                    chain.push({
                        hookId: hook.id,
                        hookVersion: hook.version,
                        ...(res.params ? { params: res.params } : {}),
                    });
                }
                catch (e) {
                    const err = this.wrap(e, 'HOOK_FAILED', `Hook "${hook.id}" failed on write`);
                    this.d.obs.hookError(hook.id, err);
                    if (hook.failurePolicy === 'fail-closed')
                        throw err;
                    // 'bypass': store without this transform (nothing recorded in the chain).
                }
            }
            this.assertRequiredHooks(i.sensitivity, chain);
        }
        const body = {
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
    async decode(entry, key, namespace, ctx) {
        const h = entry.header;
        if (h.formatVersion !== ENVELOPE_FORMAT_VERSION) {
            throw new CacheError(`Unsupported envelope version ${h.formatVersion}`, 'SERIALIZATION_FAILED', { retryable: false });
        }
        await this.verifySeal(entry, key);
        let payload = entry.payload;
        for (let n = h.hookChain.length - 1; n >= 0; n--) {
            const link = h.hookChain[n];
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
            }
            catch (e) {
                const err = this.wrap(e, 'HOOK_FAILED', `Hook "${link.hookId}" failed on read`);
                this.d.obs.hookError(link.hookId, err);
                throw err;
            }
        }
        return this.deserialize(payload, h.serializerId, ctx);
    }
    /** Rewrites expiry fields and re-seals (payload untouched). Used by `touch`. */
    async reseal(entry, key, patch) {
        const { integrity: _old, staleAt: _oldStale, ...rest } = entry.header;
        const body = {
            ...rest,
            expiresAt: patch.expiresAt,
            ...(patch.staleAt !== undefined ? { staleAt: patch.staleAt } : {}),
        };
        const integrity = await this.seal(key, body, entry.payload);
        return { header: { ...body, integrity }, payload: entry.payload };
    }
    // ── internals ─────────────────────────────────────────────────────────────
    async seal(key, header, payload) {
        const sealer = this.d.integrity;
        const digest = await sealer.seal({ key, headerBytes: headerBytes(header), payload });
        return { algorithm: sealer.algorithm, digest, ...(sealer.keyId ? { keyId: sealer.keyId } : {}) };
    }
    async verifySeal(entry, key) {
        const seal = entry.header.integrity;
        if (!seal) {
            if (this.d.safety.requireIntegrity)
                throw this.violation('missing integrity seal');
            return;
        }
        const ok = seal.algorithm === this.d.integrity.algorithm &&
            (await this.d.integrity.verify({ key, headerBytes: headerBytes(entry.header), payload: entry.payload }, seal));
        if (!ok)
            throw this.violation('integrity seal mismatch');
    }
    /** Data-safety policy: sensitive data must never be stored without its mandatory transforms. */
    assertRequiredHooks(sensitivity, chain) {
        const required = this.d.safety.requiredHooksBySensitivity[sensitivity] ?? [];
        const missing = required.filter((id) => !chain.some((c) => c.hookId === id));
        if (missing.length > 0) {
            throw new CacheError(`Refusing to store ${sensitivity} data: required hook(s) not applied: ${missing.join(', ')}`, 'POLICY_VIOLATION', { retryable: false });
        }
    }
    violation(reason) {
        return new CacheError(`Integrity violation: ${reason}`, 'INTEGRITY_VIOLATION', { retryable: false });
    }
    wrap(e, code, message) {
        if (e instanceof CacheError)
            return e;
        const detail = e instanceof Error ? e.message : String(e);
        return new CacheError(`${message}: ${detail}`, code, { retryable: false, cause: e });
    }
}
