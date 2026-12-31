import { CallerContext, DurationMs, EpochMs, IOperationContextFactory, OperationContext } from "./../../types";
/**
 * Enterprise-grade, production-ready implementation of `IOperationContextFactory`.
 *
 * Manages the creation and derivation of per-call execution contexts (`OperationContext`).
 * It handles robust signal merging (combining caller signals, absolute timeouts, and engine
 * shutdown lifecycles), absolute epoch deadline clamping, and W3C-compliant trace context
 * propagation across distributed asynchronous operations.
 *
 * @public
 */
export declare class OperationContextFactory implements IOperationContextFactory {
    private readonly defaultTimeoutMs;
    private readonly engineShutdownSignal?;
    private readonly clock;
    private operationIdCounter;
    /**
     * Creates a new instance of `OperationContextFactory`.
     *
     * @param options - Configuration options for default timeouts, time source, and engine lifecycle signals.
     */
    constructor(options?: {
        readonly defaultTimeoutMs?: DurationMs;
        readonly engineShutdownSignal?: AbortSignal;
        readonly clock?: {
            now(): EpochMs;
        };
    });
    /**
     * Creates a fully-qualified {@link OperationContext} from an optional raw {@link CallerContext}.
     *
     * Enforces the following rules:
     * - Generates a unique operation identifier if not provided via trace context.
     * - Computes absolute epoch deadlines by combining timeouts and caller-supplied values.
     * - Merges caller abort signals with the global engine shutdown signal.
     *
     * @param caller - The optional caller-supplied context options.
     * @returns A fully initialized, immutable `OperationContext`.
     */
    create(caller: CallerContext | undefined): OperationContext;
    /**
     * Derives a child {@link OperationContext} from a parent context, applying selective overrides.
     *
     * Enforces the following rules:
     * - Inherits parent tenancy, trace metadata, and priority unless explicitly overridden.
     * - Clamps deadlines to inherit the *earlier* of parent or child deadlines.
     * - Merges parent and child abort signals correctly.
     * - Merges attributes immutably.
     *
     * @param parent - The parent operation context.
     * @param overrides - Optional partial properties to override in the child context.
     * @returns A new, immutable child `OperationContext`.
     */
    derive(parent: OperationContext, overrides?: Partial<Pick<OperationContext, 'signal' | 'deadline' | 'attributes'>>): OperationContext;
    /**
     * Merges multiple optional signals, absolute deadlines, and shutdown signals into a single `AbortSignal`.
     *
     * @internal
     */
    private mergeSignals;
    /**
     * Combines an array of abort signals and an optional deadline into a single unified `AbortSignal`.
     *
     * @internal
     */
    private mergeSignalsFromList;
    /**
     * Utility to combine multiple `AbortSignal`s into one using standard `AbortSignal.any`
     * if available, with a robust fallback implementation for older JavaScript runtimes.
     *
     * @internal
     */
    private combineAbortSignals;
}
//# sourceMappingURL=context.d.ts.map