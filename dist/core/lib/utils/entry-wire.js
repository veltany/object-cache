/**
 * JSON-safe form of an {@link EntryHeader} shared by the persistent adapters (Redis, SQLite).
 * The only non-JSON value in a header is `integrity.digest` (bytes), stored as base64.
 */
export function headerToWire(h) {
    const { integrity, ...rest } = h;
    return integrity
        ? { ...rest, integrity: { ...integrity, digest: Buffer.from(integrity.digest).toString('base64') } }
        : rest;
}
/** @throws Error when `w` does not have the shape of a header written by {@link headerToWire}. */
export function headerFromWire(w) {
    if (typeof w.formatVersion !== 'number' ||
        typeof w.expiresAt !== 'number' ||
        typeof w.createdAt !== 'number' ||
        (w.kind !== 'value' && w.kind !== 'negative') ||
        !Array.isArray(w.hookChain) ||
        !Array.isArray(w.tags)) {
        throw new Error('invalid header shape');
    }
    const integrity = w.integrity;
    if (integrity && typeof integrity.digest === 'string') {
        return { ...w, integrity: { ...integrity, digest: new Uint8Array(Buffer.from(integrity.digest, 'base64')) } };
    }
    return w;
}
