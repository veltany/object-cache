import type { Bytes, IIntegritySealer, IntegrityMaterial, IntegritySeal } from './../../../types';
/**
 * Unkeyed SHA-256 seal. Detects storage corruption and entries moved between keys.
 * It does NOT stop a malicious writer with backend access — use {@link HmacIntegritySealer} for that.
 */
export declare class Sha256IntegritySealer implements IIntegritySealer {
    readonly algorithm = "sha256";
    seal(m: IntegrityMaterial): Bytes;
    verify(m: IntegrityMaterial, seal: IntegritySeal): boolean;
}
/**
 * HMAC-SHA256 seal with key rotation: new entries use `activeKeyId`; old entries verify against
 * whichever key id is recorded in their seal. Remove a key from `secrets` to revoke its entries.
 */
export declare class HmacIntegritySealer implements IIntegritySealer {
    private readonly secrets;
    readonly algorithm = "hmac-sha256";
    readonly keyId: string;
    constructor(secrets: Readonly<Record<string, Uint8Array | string>>, activeKeyId: string);
    seal(m: IntegrityMaterial): Bytes;
    verify(m: IntegrityMaterial, seal: IntegritySeal): boolean;
}
//# sourceMappingURL=index.d.ts.map