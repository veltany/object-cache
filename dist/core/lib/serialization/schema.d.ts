import { ISchema, SchemaResult } from "./../../../types";
/**
 * Enterprise-grade Zod/Valibot runtime schema validation adapter.
 *
 * Implements {@link ISchema<T>} to bridge compile-time TypeScript types with
 * runtime validation, ensuring cached bytes are treated as untrusted input and
 * verified before entering application execution.
 *
 * @public
 */
export declare class ZodSchemaAdapter<T> implements ISchema<T> {
    private readonly validator;
    private readonly migrationHandlers?;
    /**
     * Creates a new instance of `ZodSchemaAdapter`.
     *
     * @param validator - A schema validator object providing a `.safeParse()` method (e.g., Zod schema).
     * @param migrationHandlers - Optional map of schema version numbers to migration functions.
     */
    constructor(validator: {
        safeParse(input: unknown): {
            success: boolean;
            data?: T;
            error?: {
                issues: {
                    message: string;
                }[];
            };
        };
    }, migrationHandlers?: Record<number, (input: unknown) => SchemaResult<T>>);
    /**
     * Validates raw input against the defined schema at runtime.
     *
     * @param input - The untrusted input object.
     * @returns A `SchemaResult<T>` indicating success with the typed value or failure with error issues.
     */
    validate(input: unknown): SchemaResult<T>;
    /**
     * Migrates older persisted schema shapes to the current version.
     *
     * @param input - The legacy persisted input data.
     * @param fromVersion - The schema version number stored in the entry header.
     * @returns Migrated `SchemaResult<T>`, or `undefined` to treat as a cache miss if migration is impossible.
     */
    migrate(input: unknown, fromVersion: number): SchemaResult<T> | undefined;
}
//# sourceMappingURL=schema.d.ts.map