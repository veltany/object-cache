import type { EntryHeader } from './../../../types';
/**
 * JSON-safe form of an {@link EntryHeader} shared by the persistent adapters (Redis, SQLite).
 * The only non-JSON value in a header is `integrity.digest` (bytes), stored as base64.
 */
export declare function headerToWire(h: EntryHeader): Record<string, unknown>;
/** @throws Error when `w` does not have the shape of a header written by {@link headerToWire}. */
export declare function headerFromWire(w: Record<string, unknown>): EntryHeader;
//# sourceMappingURL=entry-wire.d.ts.map