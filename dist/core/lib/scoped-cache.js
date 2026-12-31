import { CacheError } from './error';
import { passthroughSchema } from './utils';
/*
 * Capability-based sharing of a global cache engine.
 *
 * The composition root keeps the engine. Each module receives ONLY a `CacheNamespaceFactory`
 * (a "capability"): it can create namespaces under its own name-space and use them, nothing else —
 * no start/shutdown, no health/stats/events, no ops, no other module's data, no raw backends/hooks.
 */
// ════════════════════════════════════════════════════════════════════════════
// Implementation
// ════════════════════════════════════════════════════════════════════════════
const SCOPE_ID = /^[a-z0-9][a-z0-9_-]{0,23}$/;
/** No dots: `<scope>.<name>` is therefore unambiguous and one scope can never forge another's prefix. */
const LOCAL_NAME = /^[A-Za-z0-9_-]{1,32}$/;
const SENSITIVITY_ORDER = ['public', 'internal', 'confidential', 'restricted'];
const denied = (message, retryable = false) => new CacheError(message, 'POLICY_VIOLATION', { retryable });
/** Revocation switch + token-bucket rate limiter shared by everything a scope produces. */
class ScopeGuard {
    scope;
    maxOps;
    revoked = false;
    tokens;
    last = Date.now();
    constructor(scope, maxOps) {
        this.scope = scope;
        this.maxOps = maxOps;
        this.tokens = maxOps ?? 0;
    }
    /** Throws if revoked; does not consume rate-limit tokens (used when deriving handles). */
    assertActive() {
        if (this.revoked)
            throw denied(`Cache scope "${this.scope}" has been revoked`);
    }
    enter(cost = 1) {
        if (this.revoked)
            throw denied(`Cache scope "${this.scope}" has been revoked`);
        if (this.maxOps === undefined)
            return;
        const now = Date.now();
        this.tokens = Math.min(this.maxOps, this.tokens + ((now - this.last) / 1000) * this.maxOps);
        this.last = now;
        if (this.tokens < 1)
            throw new CacheError(`Cache scope "${this.scope}" rate limit exceeded`, 'BULKHEAD_REJECTED', { retryable: true });
        this.tokens -= Math.min(cost, this.maxOps);
    }
}
/** Enforces TTL caps and removes options a module must not control. */
class Sanitizer {
    scope;
    maxTtlMs;
    constructor(scope, maxTtlMs) {
        this.scope = scope;
        this.maxTtlMs = maxTtlMs;
    }
    cap(ms) {
        return this.maxTtlMs === undefined ? ms : Math.min(ms, this.maxTtlMs);
    }
    /** Strips `tiers`, clamps TTL fields, and namespaces `origin` so modules cannot trip each other's breakers. */
    opts(options) {
        if (!options)
            return options;
        // Work on a loosely-typed copy: a spread of a generic `O` keeps type `O`, which has no index signature.
        const c = { ...options };
        delete c.tiers;
        for (const k of ['ttlMs', 'staleTtlMs', 'negativeTtlMs']) {
            const v = c[k];
            if (typeof v === 'number')
                c[k] = this.cap(v);
        }
        if (typeof c.origin === 'string')
            c.origin = `${this.scope}:${c.origin}`;
        return c;
    }
    defaults(d) {
        if (!d)
            return d;
        // NamespaceDefaults is readonly: build a new object instead of assigning to fields.
        return {
            ...d,
            ...(d.ttlMs !== undefined ? { ttlMs: this.cap(d.ttlMs) } : {}),
            ...(d.staleTtlMs !== undefined ? { staleTtlMs: this.cap(d.staleTtlMs) } : {}),
            ...(d.negativeTtlMs !== undefined ? { negativeTtlMs: this.cap(d.negativeTtlMs) } : {}),
        };
    }
    /** A fetcher may also set TTLs on its result — clamp those too. */
    result(r) {
        if (r.kind !== 'value')
            return r;
        return {
            ...r,
            ...(r.ttlMs !== undefined ? { ttlMs: this.cap(r.ttlMs) } : {}),
            ...(r.staleTtlMs !== undefined ? { staleTtlMs: this.cap(r.staleTtlMs) } : {}),
        };
    }
}
/**
 * Wraps a handle in a plain frozen object that only exposes the `ITypedCache` API.
 * (TypeScript `private` is compile-time only: handing out the real `TypedCache` would let untrusted JS
 * reach the engine through its fields. This facade closes over the handle instead.)
 */
function seal(inner, local, g, s) {
    const gate = (cost, fn) => {
        try {
            g.enter(cost);
        }
        catch (e) {
            return Promise.reject(e);
        }
        return fn();
    };
    const batchCost = (n) => Math.max(1, Math.ceil(n / 50));
    const fetcher = (f) => (ctx) => f(ctx).then((r) => s.result(r));
    const batchFetcher = (f) => async (keys, ctx) => {
        const map = await f(keys, ctx);
        return new Map([...map].map(([k, r]) => [k, s.result(r)]));
    };
    const api = {
        namespace: local,
        get: (key, o) => gate(1, () => inner.get(key, s.opts(o))),
        lookup: (key, o) => gate(1, () => inner.lookup(key, s.opts(o))),
        has: (key, o) => gate(1, () => inner.has(key, s.opts(o))),
        set: (key, value, o) => gate(1, () => inner.set(key, value, s.opts(o))),
        delete: (key, o) => gate(1, () => inner.delete(key, s.opts(o))),
        touch: (key, ttlMs, o) => gate(1, () => inner.touch(key, s.cap(ttlMs), s.opts(o))),
        getMany: (keys, o) => gate(batchCost(keys.length), () => inner.getMany(keys, s.opts(o))),
        setMany: (entries, o) => gate(batchCost(entries instanceof Map ? entries.size : 50), () => inner.setMany(entries, s.opts(o))),
        deleteMany: (keys, o) => gate(batchCost(keys.length), () => inner.deleteMany(keys, s.opts(o))),
        getOrFetch: (key, f, o) => gate(1, () => inner.getOrFetch(key, fetcher(f), s.opts(o))),
        getOrFetchEntry: (key, f, o) => gate(1, () => inner.getOrFetchEntry(key, fetcher(f), s.opts(o))),
        getOrFetchMany: (keys, f, o) => gate(batchCost(keys.length), () => inner.getOrFetchMany(keys, batchFetcher(f), s.opts(o))),
        refresh: (key, f, o) => gate(1, () => inner.refresh(key, fetcher(f), s.opts(o))),
        update: (key, updater, o) => gate(1, () => inner.update(key, updater, s.opts(o))),
        memoize(fn, keyFn, defaults) {
            const memoized = inner.memoize((...args) => fn(...args).then((r) => s.result(r)), keyFn, s.opts(defaults));
            return (...args) => gate(1, () => memoized(...args));
        },
        invalidateByTag: (tag, o) => gate(1, () => inner.invalidateByTag(tag, s.opts(o))),
        clear: (o) => gate(1, () => inner.clear(s.opts(o))),
        // Derived handles must be sealed too, or they would leak the underlying TypedCache.
        forTenant: (tenantId) => {
            g.assertActive();
            return seal(inner.forTenant(tenantId), local, g, s);
        },
        withDefaults: (defaults) => {
            g.assertActive();
            return seal(inner.withDefaults(s.defaults(defaults) ?? {}), local, g, s);
        },
        withSchema(schema) {
            g.assertActive();
            return seal(inner.withSchema(schema), local, g, s);
        },
    };
    return Object.freeze(api);
}
/**
 * Creates a restricted, revocable view of the engine for one module/service.
 *
 * Guarantees:
 * - **Isolation**: every namespace is physically `<scope>.<name>`; a module cannot address (read, clear,
 *   shadow or invalidate) another module's data, and `origin` names are scoped so breakers are not shared.
 * - **No engine access**: only {@link CacheNamespaceFactory} escapes; handles are sealed facades.
 * - **Governed**: sensitivity floor, TTL/value-size caps, namespace quota, optional rate limit; serializers,
 *   hooks and backends only from the policy's allow-lists (backends by name).
 * - **Revocable**: `grant.revoke()` kills the factory and all handles at once.
 * - **Domain-owned schemas**: modules bring their own `ISchema` (or none).
 *
 * Observability comes for free: engine metrics/events are labelled with the physical namespace, i.e. per module.
 *
 * Trust boundary: this is in-process capability security. It only holds if untrusted code cannot obtain
 * the engine another way (an exported singleton, `globalThis`, `require` of your composition module).
 * For hostile code, put the cache behind a process/network boundary instead.
 *
 * @example
 * ```ts
 * // composition root
 * const billing = createCacheScope(engine, 'billing', {
 *   maxTtlMs: 3_600_000, minSensitivity: 'confidential', allowedHooks: ['aes-gcm'], maxOpsPerSecond: 2_000,
 * });
 * initBilling(billing.cache);        // only the factory crosses the boundary
 * // later: billing.revoke();
 *
 * // inside the billing module
 * const invoices = cache.namespace<Invoice>({ name: 'invoices', schemaVersion: 1, schema: invoiceSchema, hooks: ['aes-gcm'] });
 * ```
 */
export function createCacheScope(host, scopeId, policy = {}) {
    if (!SCOPE_ID.test(scopeId))
        throw denied('scopeId must match [a-z0-9][a-z0-9_-]{0,23}');
    const guard = new ScopeGuard(scopeId, policy.maxOpsPerSecond);
    const sanitizer = new Sanitizer(scopeId, policy.maxTtlMs);
    const maxNamespaces = policy.maxNamespaces ?? 16;
    const floor = SENSITIVITY_ORDER.indexOf(policy.minSensitivity ?? 'internal');
    const created = new Map();
    const factory = Object.freeze({
        scope: scopeId,
        namespace(def) {
            guard.enter();
            if (!LOCAL_NAME.test(def.name))
                throw denied('namespace name must match [A-Za-z0-9_-]{1,32}');
            const existing = created.get(def.name);
            if (existing) {
                if (existing.schemaVersion !== def.schemaVersion || existing.serializerId !== def.serializerId) {
                    throw denied(`Namespace "${def.name}" already exists with a different schemaVersion/serializer`);
                }
                return existing.handle;
            }
            if (created.size >= maxNamespaces)
                throw denied(`Scope "${scopeId}" reached its namespace quota (${maxNamespaces})`);
            if (def.serializerId !== undefined && !policy.allowedSerializers?.includes(def.serializerId)) {
                throw denied(`Serializer "${def.serializerId}" is not allowed for scope "${scopeId}"`);
            }
            for (const h of def.hooks ?? []) {
                if (!policy.allowedHooks?.includes(h))
                    throw denied(`Hook "${h}" is not allowed for scope "${scopeId}"`);
            }
            let backend;
            if (def.backend !== undefined) {
                backend = policy.backends?.[def.backend];
                if (!backend)
                    throw denied(`Unknown backend "${def.backend}" for scope "${scopeId}"`);
            }
            const requested = SENSITIVITY_ORDER.indexOf(def.sensitivity ?? SENSITIVITY_ORDER[floor]);
            if (requested < 0)
                throw denied('invalid sensitivity');
            const sensitivity = SENSITIVITY_ORDER[Math.max(requested, floor)]; // stricter wins
            const maxValueBytes = Math.min(def.maxValueBytes ?? Infinity, policy.maxValueBytes ?? Infinity);
            const ttlDefaults = sanitizer.defaults({
                ...def.defaults,
                ...(policy.maxTtlMs !== undefined ? { ttlMs: def.defaults?.ttlMs ?? Math.min(60000, policy.maxTtlMs) } : {}),
            });
            const physical = {
                name: `${scopeId}.${def.name}`,
                schemaVersion: def.schemaVersion,
                schema: def.schema ?? passthroughSchema(),
                sensitivity,
                ...(def.serializerId !== undefined ? { serializerId: def.serializerId } : {}),
                ...(def.hooks ? { hooks: [...def.hooks] } : {}),
                ...(backend ? { backend } : {}),
                ...(Number.isFinite(maxValueBytes) ? { maxValueBytes } : {}),
                ...(def.multiTenant !== undefined ? { multiTenant: def.multiTenant } : {}),
                ...(ttlDefaults ? { defaults: ttlDefaults } : {}),
            };
            const handle = seal(host.namespace(physical), def.name, guard, sanitizer);
            created.set(def.name, { schemaVersion: def.schemaVersion, serializerId: def.serializerId, handle: handle });
            return handle;
        },
    });
    return Object.freeze({
        cache: factory,
        revoke: () => {
            guard.revoked = true;
        },
        get revoked() {
            return guard.revoked;
        },
    });
}
