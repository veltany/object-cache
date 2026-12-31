import { createHash, createHmac, timingSafeEqual } from 'node:crypto';
import type { Bytes, IIntegritySealer, IntegrityMaterial, IntegritySeal } from './../../../types';

interface Digester {
  update(data: Uint8Array): unknown;
  digest(): Uint8Array;
}

/** Length-prefixed framing so `(key, header, payload)` boundaries can't be shifted by an attacker. */
function digestOf(d: Digester, m: IntegrityMaterial): Bytes {
  const key = new TextEncoder().encode(m.key);
  const lengths = Buffer.alloc(12);
  lengths.writeUInt32BE(key.byteLength, 0);
  lengths.writeUInt32BE(m.headerBytes.byteLength, 4);
  lengths.writeUInt32BE(m.payload.byteLength, 8);
  d.update(lengths);
  d.update(key);
  d.update(m.headerBytes);
  d.update(m.payload);
  return new Uint8Array(d.digest());
}

function equal(a: Bytes, b: Bytes): boolean {
  return a.byteLength === b.byteLength && timingSafeEqual(a, b);
}

/**
 * Unkeyed SHA-256 seal. Detects storage corruption and entries moved between keys.
 * It does NOT stop a malicious writer with backend access — use {@link HmacIntegritySealer} for that.
 */
export class Sha256IntegritySealer implements IIntegritySealer {
  public readonly algorithm = 'sha256';

  public seal(m: IntegrityMaterial): Bytes {
    return digestOf(createHash('sha256'), m);
  }

  public verify(m: IntegrityMaterial, seal: IntegritySeal): boolean {
    return seal.algorithm === this.algorithm && equal(this.seal(m), seal.digest);
  }
}

/**
 * HMAC-SHA256 seal with key rotation: new entries use `activeKeyId`; old entries verify against
 * whichever key id is recorded in their seal. Remove a key from `secrets` to revoke its entries.
 */
export class HmacIntegritySealer implements IIntegritySealer {
  public readonly algorithm = 'hmac-sha256';
  public readonly keyId: string;

  constructor(
    private readonly secrets: Readonly<Record<string, Uint8Array | string>>,
    activeKeyId: string,
  ) {
    if (!(activeKeyId in secrets)) throw new Error(`HMAC active key id "${activeKeyId}" has no secret`);
    this.keyId = activeKeyId;
  }

  public seal(m: IntegrityMaterial): Bytes {
    return digestOf(createHmac('sha256', this.secrets[this.keyId]!), m);
  }

  public verify(m: IntegrityMaterial, seal: IntegritySeal): boolean {
    if (seal.algorithm !== this.algorithm || seal.keyId === undefined) return false;
    const secret = this.secrets[seal.keyId];
    if (secret === undefined) return false;
    return equal(digestOf(createHmac('sha256', secret), m), seal.digest);
  }
}
