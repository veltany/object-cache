import { createHash } from "node:crypto";

export interface CacheKeyOptions {
  /** Max key length. Longer keys are replaced by a SHA-256 digest. Default 250 (memcached limit). */
  maxLength?: number;
  /** Treat arrays as unordered sets ([1,2] === [2,1]). Sets are always unordered. Default true. */
  sortArrays?: boolean;
  /** Max nesting depth before throwing. Default 32. */
  maxDepth?: number;
}

const PREFIX_RE = /^[A-Za-z0-9_.\-/]+$/;
// "#<digest>" cannot collide with a literal key: no serialized value starts with "#".
const HASH_TAG = "#";
const HASH_LEN = 43; // sha256 -> base64url, no padding

/**
 * Serialization format (injective: different inputs never yield the same string):
 *   string -> s<percent-encoded>   number -> n<num>   boolean -> T | F
 *   null -> N   undefined -> U     bigint -> i<digits>   Date -> d<epoch ms>
 *   array/Set -> [a,b,...]  (elements sorted if unordered)
 *   plain object -> {k=v,...}  (keys sorted, undefined values omitted)
 * Percent-encoding escapes `: , [ ] { } =` and whitespace, so delimiters are unambiguous.
 */
function serialize(
  v: unknown,
  o: Required<CacheKeyOptions>,
  ancestors: Set<object>,
  depth: number,
): string {
  if (depth > o.maxDepth) {
    throw new TypeError(`generateCacheKey: nesting deeper than ${o.maxDepth}`);
  }

  switch (typeof v) {
    case "string":
      try {
        return "s" + encodeURIComponent(v);
      } catch {
        throw new TypeError("generateCacheKey: string contains a lone surrogate");
      }
    case "number":
      return "n" + (Object.is(v, -0) ? "0" : String(v)); // NaN/Infinity stay distinct
    case "boolean":
      return v ? "T" : "F";
    case "bigint":
      return "i" + v.toString();
    case "undefined":
      return "U";
    case "object":
      break;
    default:
      throw new TypeError(`generateCacheKey: unsupported type "${typeof v}"`);
  }

  if (v === null) return "N";
  if (v instanceof Date) return "d" + v.getTime();

  if (ancestors.has(v)) throw new TypeError("generateCacheKey: circular reference");
  ancestors.add(v);
  try {
    if (Array.isArray(v) || v instanceof Set) {
      const unordered = v instanceof Set || o.sortArrays;
      const items = Array.from(v as Iterable<unknown>, (x) =>
        serialize(x, o, ancestors, depth + 1),
      );
      // Default sort is by UTF-16 code unit: deterministic and locale-independent.
      if (unordered) items.sort();
      return "[" + items.join(",") + "]";
    }

    const proto = Object.getPrototypeOf(v);
    if (proto !== Object.prototype && proto !== null) {
      // Class instances, Map, RegExp, etc. would otherwise silently collide or leak state.
      throw new TypeError(
        `generateCacheKey: unsupported object (${proto?.constructor?.name ?? "unknown"}); pass a plain object`,
      );
    }
    const obj = v as Record<string, unknown>;
    const entries: string[] = [];
    for (const k of Object.keys(obj).sort()) {
      if (obj[k] === undefined) continue;
      entries.push(encodeURIComponent(k) + "=" + serialize(obj[k], o, ancestors, depth + 1));
    }
    return "{" + entries.join(",") + "}";
  } finally {
    ancestors.delete(v);
  }
}

export function createCacheKeyGenerator(options: CacheKeyOptions = {}) {
  const o: Required<CacheKeyOptions> = {
    maxLength: options.maxLength ?? 250,
    sortArrays: options.sortArrays ?? true,
    maxDepth: options.maxDepth ?? 32,
  };

  return function generateCacheKey(prefix: string, ...args: unknown[]): string {
    if (typeof prefix !== "string" || !PREFIX_RE.test(prefix)) {
      throw new TypeError(
        "generateCacheKey: prefix must be a non-empty string of [A-Za-z0-9_.-/]",
      );
    }
    if (prefix.length + 1 + HASH_LEN + 1 > o.maxLength) {
      throw new RangeError("generateCacheKey: prefix too long for maxLength");
    }
    if (args.length === 0) return prefix;

    const body = args.map((a) => serialize(a, o, new Set(), 0)).join(":");
    const key = `${prefix}:${body}`;
    if (key.length <= o.maxLength) return key;

    const digest = createHash("sha256").update(body).digest("base64url");
    return `${prefix}:${HASH_TAG}${digest}`;
  };
}

/**
 * Deterministic, collision-safe cache key.
 * - Same params => same key. Positional args are order-sensitive: (a, b) !== (b, a).
 * - Arrays/Sets are order-insensitive; plain-object key order is irrelevant.
 * - Types are distinguished: 1 !== "1", null !== "N" !== undefined.
 * - Throws on functions, symbols, class instances, Maps and circular data
 *   rather than producing a key that could collide.
 * - Keys over 250 chars become `prefix:#<sha256>`.
 */
export const generateCacheKey = createCacheKeyGenerator();
