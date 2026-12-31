import { ISchema } from '../../../types';
/** Returns a shallow copy of `source` without `undefined` values (safe for option merging). */
export declare function definedOnly<T extends object>(source: T | undefined): Partial<T>;
/** Splits `items` into arrays of at most `size` elements (`size` is clamped to ≥ 1). */
export declare function chunk<X>(items: readonly X[], size: number): X[][];
/**
 * Combines signals into one that aborts when ANY input aborts.
 * Uses native `AbortSignal.any` when available (Node ≥ 20.3), else a listener-based fallback.
 */
export declare function anySignal(signals: ReadonlyArray<AbortSignal | undefined>): AbortSignal;
/** Abortable sleep; rejects with `CacheError{ABORTED}` when `signal` fires. */
export declare function sleep(ms: number, signal: AbortSignal): Promise<void>;
/** Deterministic JSON (sorted keys, `undefined` omitted). Used for integrity sealing. */
export declare function canonicalJson(value: unknown): string;
/** Schema for modules that validate in their own domain: accepts everything (typed at compile time only). */
export declare function passthroughSchema<T>(): ISchema<T>;
/**
 * Exponentially-weighted moving average of origin latency per `namespace:origin`.
 * Feeds the XFetch early-refresh formula (`delta` = recompute cost).
 */
export declare class FetchCostTracker {
    private readonly ewma;
    /** Records an observed fetch duration (ms). */
    observe(key: string, ms: number): void;
    /** Smoothed fetch duration in ms (0 when unknown). */
    estimate(key: string): number;
}
/**
 * Process-wide memoization that survives bundler module duplication and hot reload.
 *
 * Next.js (and other bundlers) may evaluate the same source file several times in one process — once per
 * module graph/layer, and again on every hot update — so top-level `const x = create()` runs repeatedly.
 * `globalThis` + `Symbol.for` is shared by all of those copies, so `create` runs exactly once per key.
 *
 * Works for async factories too (the pending promise is memoized, so concurrent callers share it).
 * Changing `create`'s code requires a process restart to take effect — keep volatile definitions
 * (namespaces) OUTSIDE the singleton and rely on `namespaceRedefinition: 'replace'` in development.
 *
 * @example
 * ```ts
 * export const engine = singleton('app.cache.engine', () => cacheEngineBuilder({...}).build());
 * ```
 */
export declare function singleton<T>(key: string, create: () => T): T;
//# sourceMappingURL=index.d.ts.map