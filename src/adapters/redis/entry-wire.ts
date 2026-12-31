import { CacheError } from '../../core/lib/error';
import { Bytes, EntryHeader } from './../../types';

/**
 * Serializes an {@link EntryHeader} into its compact binary wire format (`Bytes`).
 *
 * @public
 */
export function headerToWire(header: EntryHeader): Bytes {
  const encoder = new TextEncoder();

  const encodeString = (str: string): Uint8Array => {
    const bytes = encoder.encode(str);
    const buf = new Uint8Array(2 + bytes.length);
    const view = new DataView(buf.buffer);
    view.setUint16(0, bytes.length, false); // Big-endian
    buf.set(bytes, 2);
    return buf;
  };

  const sensitivityBytes = encodeString(header.sensitivity);
  const serializerBytes = encodeString(header.serializerId);

  const tagBytesList = header.tags.map(t => encodeString(t));
  const totalTagBytes = tagBytesList.reduce((acc, b) => acc + b.length, 0);

  const hookBytesList = header.hookChain.map(hook => {
    const idBytes = encodeString(hook.hookId);
    const paramsStr = hook.params ? JSON.stringify(hook.params) : '';
    const paramsBytes = encodeString(paramsStr);
    const buf = new Uint8Array(idBytes.length + 4 + paramsBytes.length);
    const view = new DataView(buf.buffer);
    buf.set(idBytes, 0);
    view.setUint32(idBytes.length, hook.hookVersion, false);
    buf.set(paramsBytes, idBytes.length + 4);
    return buf;
  });
  const totalHookBytes = hookBytesList.reduce((acc, b) => acc + b.length, 0);

  const fixedHeaderSize = 1 + 1 + 4 + 8 + 8 + 1 + (header.staleAt !== undefined ? 8 : 0) + 4 + 1 + 4;
  const totalSize = fixedHeaderSize + sensitivityBytes.length + serializerBytes.length + 2 + totalTagBytes + 2 + totalHookBytes;

  const resultBuffer = new Uint8Array(totalSize);
  const view = new DataView(resultBuffer.buffer);
  let offset = 0;

  resultBuffer[offset++] = 0x43; // 'C'
  resultBuffer[offset++] = header.formatVersion ?? 1;

  view.setUint32(offset, header.schemaVersion, false);
  offset += 4;

  view.setFloat64(offset, header.createdAt, false);
  offset += 8;
  view.setFloat64(offset, header.expiresAt, false);
  offset += 8;

  if (header.staleAt !== undefined) {
    resultBuffer[offset++] = 1;
    view.setFloat64(offset, header.staleAt, false);
    offset += 8;
  } else {
    resultBuffer[offset++] = 0;
  }

  view.setUint32(offset, header.generation, false);
  offset += 4;
  resultBuffer[offset++] = header.kind === 'negative' ? 1 : 0;
  view.setUint32(offset, header.cost, false);
  offset += 4;

  resultBuffer.set(sensitivityBytes, offset);
  offset += sensitivityBytes.length;

  resultBuffer.set(serializerBytes, offset);
  offset += serializerBytes.length;

  view.setUint16(offset, header.tags.length, false);
  offset += 2;
  for (const tagBytes of tagBytesList) {
    resultBuffer.set(tagBytes, offset);
    offset += tagBytes.length;
  }

  view.setUint16(offset, header.hookChain.length, false);
  offset += 2;
  for (const hookBytes of hookBytesList) {
    resultBuffer.set(hookBytes, offset);
    offset += hookBytes.length;
  }

  return resultBuffer;
}

/**
 * Deserializes an {@link EntryHeader} from its compact binary wire format (`Bytes`).
 *
 * @throws {CacheError} With code `'SERIALIZATION_FAILED'` if the buffer is malformed or corrupted.
 * @public
 */
export function headerFromWire(bytes: Bytes): EntryHeader {
  if (!bytes || bytes.byteLength < 30) {
    throw new CacheError('Invalid wire header: buffer too short', 'SERIALIZATION_FAILED', { retryable: false });
  }

  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const decoder = new TextDecoder();
  let offset = 0;

  const magic = bytes[offset++];
  if (magic !== 0x43) {
    throw new CacheError(`Invalid wire header magic byte: 0x${magic?.toString(16)}`, 'SERIALIZATION_FAILED', { retryable: false });
  }
 

    const formatVersion = bytes[offset++];
  if (formatVersion === undefined) {
    throw new CacheError('Invalid wire header: missing format version', 'SERIALIZATION_FAILED', { retryable: false });
  }

  const schemaVersion = view.getUint32(offset, false);
  offset += 4;

  const createdAt = view.getFloat64(offset, false);
  offset += 8;
  const expiresAt = view.getFloat64(offset, false);
  offset += 8;

  const hasStaleAt = bytes[offset++] === 1;
  let staleAt: number | undefined = undefined;
  if (hasStaleAt) {
    staleAt = view.getFloat64(offset, false);
    offset += 8;
  }

  const generation = view.getUint32(offset, false);
  offset += 4;
  const kindVal = bytes[offset++];
  const kind: 'value' | 'negative' = kindVal === 1 ? 'negative' : 'value';
  const cost = view.getUint32(offset, false);
  offset += 4;

  const decodeString = (): string => {
    const len = view.getUint16(offset, false);
    offset += 2;
    const strBytes = new Uint8Array(bytes.buffer, bytes.byteOffset + offset, len);
    offset += len;
    return decoder.decode(strBytes);
  };

  const sensitivity = decodeString() as any;
  const serializerId = decodeString();

  const tagCount = view.getUint16(offset, false);
  offset += 2;
  const tags: string[] = [];
  for (let i = 0; i < tagCount; i++) {
    tags.push(decodeString());
  }

  const hookCount = view.getUint16(offset, false);
  offset += 2;
  const hookChain: Array<{ hookId: string; hookVersion: number; params?: Record<string, string | number> }> = [];
  for (let i = 0; i < hookCount; i++) {
    const hookId = decodeString();
    const hookVersion = view.getUint32(offset, false);
    offset += 4;
    const paramsStr = decodeString();
    let params: Record<string, string | number> | undefined = undefined;
    if (paramsStr.length > 0) {
      try {
        params = JSON.parse(paramsStr) as Record<string, string | number>;
      } catch {
        params = {};
      }
    }
    hookChain.push({ hookId, hookVersion, params });
  }

  return {
    formatVersion,
    schemaVersion,
    serializerId,
    hookChain,
    createdAt,
    expiresAt,
    staleAt,
    tags,
    generation,
    kind,
    cost,
    sensitivity
  };
}
