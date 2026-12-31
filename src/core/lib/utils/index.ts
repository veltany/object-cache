import { ISchema } from '../../../types';
import { CacheError } from './../error';

/** Returns a shallow copy of `source` without `undefined` values (safe for option merging). */
export function definedOnly<T extends object>(source: T | undefined): Partial<T> {
  if (!source) return {};
  return Object.fromEntries(Object.entries(source).filter(([, v]) => v !== undefined)) as Partial<T>;
}

/** Splits `items` into arrays of at most `size` elements (`size` is clamped to ≥ 1). */
export function chunk<X>(items: readonly X[], size: number): X[][] {
  const n = Math.max(1, Math.floor(size));
  const out: X[][] = [];
  for (let i = 0; i < items.length; i += n) out.push(items.slice(i, i + n));
  return out;
}

/**
 * Combines signals into one that aborts when ANY input aborts.
 * Uses native `AbortSignal.any` when available (Node ≥ 20.3), else a listener-based fallback.
 */
export function anySignal(signals: ReadonlyArray<AbortSignal | undefined>): AbortSignal {
  const list = signals.filter((s): s is AbortSignal => s !== undefined);
  if (list.length === 0) return new AbortController().signal;
  if (list.length === 1) return list[0]!;
  const native = (AbortSignal as unknown as { any?: (s: AbortSignal[]) => AbortSignal }).any;
  if (native) return native.call(AbortSignal, list);
  const controller = new AbortController();
  for (const s of list) {
    if (s.aborted) {
      controller.abort(s.reason);
      break;
    }
    s.addEventListener('abort', () => controller.abort(s.reason), { once: true });
  }
  return controller.signal;
}

/** Abortable sleep; rejects with `CacheError{ABORTED}` when `signal` fires. */
export function sleep(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise<void>((resolve, reject) => {
    if (signal.aborted) {
      reject(new CacheError('Operation aborted', 'ABORTED', { retryable: false }));
      return;
    }
    const onAbort = (): void => {
      clearTimeout(timer);
      reject(new CacheError('Operation aborted', 'ABORTED', { retryable: false }));
    };
    const timer = setTimeout(() => {
      signal.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    signal.addEventListener('abort', onAbort, { once: true });
  });
}

/** Deterministic JSON (sorted keys, `undefined` omitted). Used for integrity sealing. */
export function canonicalJson(value: unknown): string {
  if (value === null || typeof value !== 'object') return JSON.stringify(value) ?? 'null';
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(',')}]`;
  const o = value as Record<string, unknown>;
  const body = Object.keys(o)
    .filter((k) => o[k] !== undefined)
    .sort()
    .map((k) => `${JSON.stringify(k)}:${canonicalJson(o[k])}`)
    .join(',');
  return `{${body}}`;
}





/** Schema for modules that validate in their own domain: accepts everything (typed at compile time only). */
export function passthroughSchema<T>(): ISchema<T> {
  return { validate: (input) => ({ ok: true, value: input as T }) };
}



/**
 * Exponentially-weighted moving average of origin latency per `namespace:origin`.
 * Feeds the XFetch early-refresh formula (`delta` = recompute cost).
 */
export class FetchCostTracker {
  private readonly ewma = new Map<string, number>();

  /** Records an observed fetch duration (ms). */
  public observe(key: string, ms: number): void {
    const prev = this.ewma.get(key);
    this.ewma.set(key, prev === undefined ? ms : prev * 0.8 + ms * 0.2);
  }

  /** Smoothed fetch duration in ms (0 when unknown). */
  public estimate(key: string): number {
    return this.ewma.get(key) ?? 0;
  }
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
export function singleton<T>(key: string, create: () => T): T {
  const slot = Symbol.for(key);
  const store = globalThis as unknown as Record<symbol, unknown>;
  if (!(slot in store)) store[slot] = create();
  return store[slot] as T;
}
