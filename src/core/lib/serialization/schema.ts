import {
    ISchema,
    SchemaResult
} from "./../../../types";

/**
 * Enterprise-grade Zod/Valibot runtime schema validation adapter.
 *
 * Implements {@link ISchema<T>} to bridge compile-time TypeScript types with
 * runtime validation, ensuring cached bytes are treated as untrusted input and
 * verified before entering application execution.
 *
 * @public
 */
export class ZodSchemaAdapter<T> implements ISchema<T> {
  private readonly validator: { safeParse(input: unknown): { success: boolean; data?: T; error?: { issues: { message: string }[] } } };
  private readonly migrationHandlers?: Record<number, (input: unknown) => SchemaResult<T>>;

  /**
   * Creates a new instance of `ZodSchemaAdapter`.
   *
   * @param validator - A schema validator object providing a `.safeParse()` method (e.g., Zod schema).
   * @param migrationHandlers - Optional map of schema version numbers to migration functions.
   */
  constructor(
    validator: { safeParse(input: unknown): { success: boolean; data?: T; error?: { issues: { message: string }[] } } },
    migrationHandlers?: Record<number, (input: unknown) => SchemaResult<T>>
  ) {
    this.validator = validator;
    this.migrationHandlers = migrationHandlers;
  }

  /**
   * Validates raw input against the defined schema at runtime.
   *
   * @param input - The untrusted input object.
   * @returns A `SchemaResult<T>` indicating success with the typed value or failure with error issues.
   */
  public validate(input: unknown): SchemaResult<T> {
    const result = this.validator.safeParse(input);
    if (result.success && result.data !== undefined) {
      return { ok: true, value: result.data };
    }

    const issues = result.error?.issues?.map(issue => issue.message) ?? ['Unknown validation error'];
    return { ok: false, issues };
  }

  /**
   * Migrates older persisted schema shapes to the current version.
   *
   * @param input - The legacy persisted input data.
   * @param fromVersion - The schema version number stored in the entry header.
   * @returns Migrated `SchemaResult<T>`, or `undefined` to treat as a cache miss if migration is impossible.
   */
  public migrate(input: unknown, fromVersion: number): SchemaResult<T> | undefined {
    if (!this.migrationHandlers || !this.migrationHandlers[fromVersion]) {
      return undefined;
    }
    try {
      return this.migrationHandlers[fromVersion](input);
    } catch {
      return undefined;
    }
  }
}
