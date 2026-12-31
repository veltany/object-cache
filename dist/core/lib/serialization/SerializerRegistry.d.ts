import { ISerializer, ISerializerRegistry } from "./../../../types";
/**
 * Centralized registry for managing multiple serializers within the cache engine.
 *
 * Resolves serializers by ID on read and namespace configuration on write.
 *
 * @public
 */
export declare class SerializerRegistry implements ISerializerRegistry {
    private readonly serializers;
    readonly defaultId: string;
    /**
     * Creates a new instance of `SerializerRegistry`.
     *
     * @param defaultSerializer - The default serializer instance to register and use.
     */
    constructor(defaultSerializer?: ISerializer);
    /**
     * Registers a new serializer in the registry.
     *
     * @param serializer - The serializer instance to register.
     */
    register(serializer: ISerializer): void;
    /**
     * Retrieves a registered serializer by its unique ID.
     *
     * @param id - The unique serializer identifier.
     * @returns The requested {@link ISerializer}.
     * @throws {CacheError} With code `'SERIALIZATION_FAILED'` if the serializer is not found.
     */
    get(id: string): ISerializer;
}
//# sourceMappingURL=SerializerRegistry.d.ts.map