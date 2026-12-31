import { Bytes, EntryHeader } from './../../types';
/**
 * Serializes an {@link EntryHeader} into its compact binary wire format (`Bytes`).
 *
 * @public
 */
export declare function headerToWire(header: EntryHeader): Bytes;
/**
 * Deserializes an {@link EntryHeader} from its compact binary wire format (`Bytes`).
 *
 * @throws {CacheError} With code `'SERIALIZATION_FAILED'` if the buffer is malformed or corrupted.
 * @public
 */
export declare function headerFromWire(bytes: Bytes): EntryHeader;
//# sourceMappingURL=entry-wire.d.ts.map