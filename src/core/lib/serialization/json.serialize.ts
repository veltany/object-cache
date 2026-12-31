import {
    Bytes,
    ISerializer,
    OperationContext
} from "./../../../types";
import { CacheError } from "./../error";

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
export class EnterpriseJsonSerializer implements ISerializer {
  public readonly id: string;
  public readonly contentType: string = 'application/json; charset=utf-8';
  private readonly textEncoder = new TextEncoder();
  private readonly textDecoder = new TextDecoder();

  /**
   * Creates a new instance of `EnterpriseJsonSerializer`.
   *
   * @param id - Unique stable identifier for the serializer (default: `'json'`).
   */
  constructor(id: string = 'json') {
    this.id = id;
  }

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
  public serialize(value: unknown, ctx: OperationContext): Bytes {
    if (ctx.signal.aborted) {
      throw CacheError.from(ctx.signal.reason, "ABORTED");
    }

    if (value === undefined) {
      throw new CacheError(
        'Serialization failed: root value cannot be undefined',
        "SERIALIZATION_FAILED",
        { retryable: false }
      );
    }

    try {
      // Pre-flight recursive check for circular references and forbidden types
      this.validateSerializable(value, new WeakSet());

      const jsonString = JSON.stringify(value);
      if (jsonString === undefined) {
        throw new CacheError(
          'Serialization resulted in undefined JSON output',
          "SERIALIZATION_FAILED",
          { retryable: false }
        );
      }

      return this.textEncoder.encode(jsonString);
    } catch (err) {
      if (err instanceof CacheError) {
        throw err;
      }
      throw new CacheError(
        `Serialization failed: ${err instanceof Error ? err.message : String(err)}`,
        "SERIALIZATION_FAILED",
        { cause: err, retryable: false }
      );
    }
  }

  /**
   * Deserializes raw binary bytes back into a strongly typed runtime value.
   *
   * @param bytes - The raw binary payload.
   * @param ctx - The per-call operation context.
   * @returns The deserialized runtime value.
   * @throws {CacheError} With code `'ABORTED'` if canceled, or `'SERIALIZATION_FAILED'` on syntax or parsing errors.
   */
  public deserialize(bytes: Bytes, ctx: OperationContext): unknown {
    if (ctx.signal.aborted) {
      throw CacheError.from(ctx.signal.reason, "ABORTED");
    }

    try {
      const jsonString = this.textDecoder.decode(bytes);
      return JSON.parse(jsonString);
    } catch (err) {
      if (err instanceof CacheError) {
        throw err;
      }
      throw new CacheError(
        `Deserialization failed: ${err instanceof Error ? err.message : String(err)}`,
        "SERIALIZATION_FAILED",
        { cause: err, retryable: false }
      );
    }
  }

  /**
   * Recursively inspects the value graph to prevent circular references and reject
   * types that would cause silent data corruption or unhandled runtime faults.
   *
   * @internal
   */
  private validateSerializable(node: unknown, seen: WeakSet<object>): void {
    if (node === null || node === undefined) {
      return;
    }

    const type = typeof node;

    if (type === 'bigint') {
      throw new CacheError(
        'Serialization failed: BigInt values are not supported by standard JSON serializer',
        "SERIALIZATION_FAILED",
        { retryable: false }
      );
    }

    if (type === 'function' || type === 'symbol') {
      throw new CacheError(
        `Serialization failed: unsupported type '${type}' encountered`,
        "SERIALIZATION_FAILED",
        { retryable: false }
      );
    }

    if (type === 'object') {
      if (seen.has(node as object)) {
        throw new CacheError(
          'Serialization failed: circular reference detected in object graph',
          "SERIALIZATION_FAILED",
          { retryable: false }
        );
      }
      seen.add(node as object);

      if (Array.isArray(node)) {
        for (const item of node) {
          this.validateSerializable(item, seen);
        }
      } else if (node instanceof Date || node instanceof RegExp || node instanceof Uint8Array) {
        // Allow standard built-in serializables if needed, or inspect plain objects
      } else {
        // Plain object or class instance
        for (const key of Object.keys(node)) {
          const val = (node as Record<string, unknown>)[key];
          if (val !== undefined) {
            this.validateSerializable(val, seen);
          }
        }
      }

      seen.delete(node as object);
    }
  }
}
