


import {
    ISerializer,
    ISerializerRegistry
} from "./../../../types";
import { CacheError } from "./../error";
import { EnterpriseJsonSerializer } from "./json.serialize";
/**
 * Centralized registry for managing multiple serializers within the cache engine.
 *
 * Resolves serializers by ID on read and namespace configuration on write.
 *
 * @public
 */
export class SerializerRegistry implements ISerializerRegistry {
  private readonly serializers = new Map<string, ISerializer>();
  public readonly defaultId: string;

  /**
   * Creates a new instance of `SerializerRegistry`.
   *
   * @param defaultSerializer - The default serializer instance to register and use.
   */
  constructor(defaultSerializer: ISerializer = new EnterpriseJsonSerializer()) {
    this.defaultId = defaultSerializer.id;
    this.register(defaultSerializer);
  }

  /**
   * Registers a new serializer in the registry.
   *
   * @param serializer - The serializer instance to register.
   */
  public register(serializer: ISerializer): void {
    if (!serializer.id) {
      throw new CacheError(
        'Serializer registration failed: serializer must provide a valid non-empty id',
        "SERIALIZATION_FAILED",
        { retryable: false }
      );
    }
    this.serializers.set(serializer.id, serializer);
  }

  /**
   * Retrieves a registered serializer by its unique ID.
   *
   * @param id - The unique serializer identifier.
   * @returns The requested {@link ISerializer}.
   * @throws {CacheError} With code `'SERIALIZATION_FAILED'` if the serializer is not found.
   */
  public get(id: string): ISerializer {
    const serializer = this.serializers.get(id);
    if (!serializer) {
      throw new CacheError(
        `Serializer not found for id: '${id}'`,
        "SERIALIZATION_FAILED",
        { retryable: false }
      );
    }
    return serializer;
  }
}

