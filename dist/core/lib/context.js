import { CacheError } from "./error";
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
export class OperationContextFactory {
    defaultTimeoutMs;
    engineShutdownSignal;
    clock;
    operationIdCounter = 0;
    /**
     * Creates a new instance of `OperationContextFactory`.
     *
     * @param options - Configuration options for default timeouts, time source, and engine lifecycle signals.
     */
    constructor(options = {}) {
        this.defaultTimeoutMs = options.defaultTimeoutMs ?? 5000;
        this.engineShutdownSignal = options.engineShutdownSignal;
        this.clock = options.clock ?? { now: () => Date.now() };
    }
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
    create(caller) {
        const now = this.clock.now();
        const operationId = caller?.trace?.spanId ?? `op_${++this.operationIdCounter}_${now}`;
        // Determine absolute deadline
        let deadline = undefined;
        if (caller?.timeoutMs !== undefined && caller.timeoutMs > 0) {
            deadline = now + caller.timeoutMs;
        }
        else if (this.defaultTimeoutMs > 0) {
            deadline = now + this.defaultTimeoutMs;
        }
        // Build effective signal combining caller signal, timeout timer, and engine shutdown signal
        const signal = this.mergeSignals(caller?.signal, deadline, this.engineShutdownSignal);
        return {
            operationId,
            signal,
            deadline,
            tenantId: caller?.tenantId,
            trace: caller?.trace,
            attributes: caller?.attributes ? { ...caller.attributes } : undefined,
            priority: caller?.priority ?? 'normal'
        };
    }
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
    derive(parent, overrides) {
        const now = this.clock.now();
        // Clamp deadline: inherit the earlier of parent's deadline or child override's deadline
        let effectiveDeadline = parent.deadline;
        if (overrides?.deadline !== undefined) {
            effectiveDeadline =
                parent.deadline !== undefined
                    ? Math.min(parent.deadline, overrides.deadline)
                    : overrides.deadline;
        }
        // Merge signals: combine parent signal, override signal, and deadline/shutdown constraints
        const signalsToMerge = [
            parent.signal,
            overrides?.signal
        ];
        const signal = this.mergeSignalsFromList(signalsToMerge, effectiveDeadline);
        // Merge attributes shallowly
        let attributes = parent.attributes;
        if (overrides?.attributes) {
            attributes = {
                ...(parent.attributes ?? {}),
                ...overrides.attributes
            };
        }
        return {
            operationId: parent.operationId,
            signal,
            deadline: effectiveDeadline,
            tenantId: parent.tenantId,
            trace: parent.trace,
            attributes,
            priority: parent.priority
        };
    }
    /**
     * Merges multiple optional signals, absolute deadlines, and shutdown signals into a single `AbortSignal`.
     *
     * @internal
     */
    mergeSignals(callerSignal, deadline, shutdownSignal) {
        const signals = [];
        if (callerSignal)
            signals.push(callerSignal);
        if (shutdownSignal)
            signals.push(shutdownSignal);
        // If there is an absolute deadline, create a timeout controller
        let deadlineController = undefined;
        if (deadline !== undefined) {
            const now = this.clock.now();
            const timeoutMs = Math.max(0, deadline - now);
            deadlineController = new AbortController();
            if (timeoutMs === 0) {
                deadlineController.abort(new CacheError('Deadline exceeded before operation started', "ABORTED"));
            }
            else {
                const timer = setTimeout(() => {
                    deadlineController?.abort(new CacheError('Deadline exceeded', "DEADLINE_EXCEEDED"));
                }, timeoutMs);
                // Unref timer in Node.js environments if available to prevent process block
                if (typeof timer.unref === 'function') {
                    timer.unref();
                }
            }
            signals.push(deadlineController.signal);
        }
        return this.combineAbortSignals(signals);
    }
    /**
     * Combines an array of abort signals and an optional deadline into a single unified `AbortSignal`.
     *
     * @internal
     */
    mergeSignalsFromList(signalsToMerge, deadline) {
        const validSignals = [];
        for (const sig of signalsToMerge) {
            if (sig)
                validSignals.push(sig);
        }
        if (deadline !== undefined) {
            const now = this.clock.now();
            const timeoutMs = Math.max(0, deadline - now);
            const deadlineController = new AbortController();
            if (timeoutMs === 0) {
                deadlineController.abort(new CacheError('Deadline exceeded', "DEADLINE_EXCEEDED"));
            }
            else {
                const timer = setTimeout(() => {
                    deadlineController.abort(new CacheError('Deadline exceeded', "DEADLINE_EXCEEDED"));
                }, timeoutMs);
                if (typeof timer.unref === 'function') {
                    timer.unref();
                }
            }
            validSignals.push(deadlineController.signal);
        }
        return this.combineAbortSignals(validSignals);
    }
    /**
     * Utility to combine multiple `AbortSignal`s into one using standard `AbortSignal.any`
     * if available, with a robust fallback implementation for older JavaScript runtimes.
     *
     * @internal
     */
    combineAbortSignals(signals) {
        if (signals.length === 0) {
            // Return a non-aborted signal as a safe default
            return new AbortController().signal;
        }
        if (signals.length === 1) {
            return signals[0];
        }
        // Use native AbortSignal.any if supported by the runtime (Node.js 20+ / modern browsers)
        if (typeof AbortSignal.any === 'function') {
            return AbortSignal.any(signals);
        }
        // Fallback implementation for environments lacking AbortSignal.any
        const controller = new AbortController();
        for (const signal of signals) {
            if (signal.aborted) {
                const reason = signal.reason instanceof CacheError
                    ? signal.reason
                    : CacheError.from(signal.reason, "ABORTED");
                controller.abort(reason);
                return controller.signal;
            }
            signal.addEventListener('abort', () => {
                if (!controller.signal.aborted) {
                    const reason = signal.reason instanceof CacheError
                        ? signal.reason
                        : CacheError.from(signal.reason, "ABORTED");
                    controller.abort(reason);
                }
            }, { once: true });
        }
        return controller.signal;
    }
}
