<div align="center">

# @veltany/object-cache

**A production-ready cache for Node.js that you can start using in three lines.**

Fast when it can be. Safe when things break. Boring to operate.

[![npm](https://img.shields.io/npm/v/@veltany/object-cache?color=cb3837&label=npm)](https://www.npmjs.com/package/@veltany/object-cache)
[![license](https://img.shields.io/npm/l/@veltany/object-cache?color=blue)](./LICENSE)
[![node](https://img.shields.io/node/v/@veltany/object-cache)](https://nodejs.org)
[![types](https://img.shields.io/badge/types-included-3178c6)](https://www.typescriptlang.org)
![status](https://img.shields.io/badge/status-beta-orange)

</div>

---

```ts
import { createCache } from "@veltany/object-cache"; // 1. import
const cache = createCache<User>(); // 2. create
await cache.set("user:42", { name: "Ada" }); // 3. use
```

That's a real cache: typed, with expiry, safe under load, and ready to grow into Redis, SQLite or
several layers at once — without changing the code that _uses_ it.

> **Beta (0.x).** It is used in production by its author, and the API may still change between minor
> versions until 1.0.

## Why you'll like it

- **Start in seconds.** No setup file, no config, no server. Add Redis later when you need it.
- **Stops the stampede.** 1,000 requests for the same missing item cause **one** trip to your database, not 1,000.
- **Keeps your app up when things break.** If your database or Redis goes down, it can keep serving the last good answer.
- **Typed end to end.** Your editor knows what comes out of the cache. Optionally it checks at runtime too.
- **Bring your own everything.** Any backend, any validation library, your own encryption or compression.
- **Grows with you.** The same code runs on a laptop, in a Next.js app, or across a fleet of servers.

## Install

```bash
npm i @veltany/object-cache
```

Works on Node.js 20.3 or newer (ESM package; Node 22+ can also `require()` it).

---

## 1. Your first cache (30 seconds)

```ts
import { createCache } from "@veltany/object-cache";

const cache = createCache<{ name: string }>();

await cache.set("user:42", { name: "Ada" });

const user = await cache.get("user:42"); // { name: "Ada" } — or undefined if missing/expired
```

Entries expire after 60 seconds by default. Change it with `createCache({ ttlMs: 5 * 60_000 })`
or per entry: `cache.set(key, value, { ttlMs: 10_000 })`.

There is nothing to start or stop — it boots itself the first time you use it.

## 2. The one trick that pays for itself: `getOrFetch`

Most caching looks like _"check the cache, if it's empty go get the data, then save it."_
`getOrFetch` does all of that in one call — and does it safely.

```ts
const user = await cache.getOrFetch(
  "user:42",
  async () => fetched(await db.users.find("42")), // only runs when the cache has nothing
  { ttlMs: 60_000 },
);
```

What you get for free:

- **One lookup, not a thousand.** Ten thousand requests arrive while the data is missing? Your database gets asked once; everyone shares the answer.
- **Cancelable.** If the caller gives up, the work is cancelled when nobody is waiting anymore.
- **Failure-friendly.** If the fetch fails and an older copy exists, you can still serve it (see below).

Return `notFound()` instead of `fetched(...)` when the thing genuinely doesn't exist.

## 3. Add validation when you want it (optional)

Types disappear at runtime. If you want the cache to **check** data as it goes in and out, give it a schema.
[Zod](https://zod.dev) is supported out of the box — but it's optional, you can use any validator (or write one in 5 lines).

```ts
import { createCache } from "@veltany/object-cache";
import { ZodSchemaAdapter } from "@veltany/object-cache/zod";
import { z } from "zod";

const users = createCache({
  name: "users",
  schema: new ZodSchemaAdapter(z.object({ id: z.string(), name: z.string() })),
});

await users.set("42", { id: "42", name: "Ada" }); // ✅
await users.set("43", { id: 43 } as any); // ❌ throws SCHEMA_VALIDATION_FAILED
```

<details>
<summary><b>No Zod? Write a schema on the fly</b></summary>

```ts
import type { ISchema } from "@veltany/object-cache";

type Point = { x: number; y: number };

const pointSchema: ISchema<Point> = {
  validate: (input) => {
    const p = input as Partial<Point> | null;
    return typeof p?.x === "number" && typeof p?.y === "number"
      ? { ok: true, value: p as Point }
      : { ok: false, issues: ["expected { x: number, y: number }"] };
  },
};

const points = createCache({ name: "points", schema: pointSchema });
```

Valibot, ArkType, io-ts, Ajv — anything that can answer "is this valid?" fits.

</details>

---

## Everyday recipes

### Show old data while fetching fresh data (stale-while-revalidate)

Users never wait for a refresh, and a flaky backend never reaches them.

```ts
const price = await prices.getOrFetch("AAPL", fetchPrice, {
  ttlMs: 30_000, // fresh for 30 seconds…
  staleTtlMs: 10 * 60_000, // …then usable for 10 more minutes while we refresh in the background
});
```

If the fetch **fails** and a stale copy exists, you get the stale copy instead of an error.

### Remember "it doesn't exist"

Stops repeated lookups for things that aren't there (missing IDs, bots, typos).

```ts
await users.getOrFetch(id, loadUser, { negativeTtlMs: 5_000 }); // loadUser returns notFound()
```

### Clear related entries in one go (tags)

```ts
await posts.set("post:1", post, { tags: ["author:7"] });
await posts.set("post:2", post2, { tags: ["author:7"] });

await posts.invalidateByTag("author:7"); // both gone
```

_(Tag invalidation works out of the box with the Redis and SQLite adapters.)_

### Many keys at once (no more N+1)

```ts
const result = await users.getOrFetchMany(ids, async (missingIds) => {
  const rows = await db.users.findMany({ where: { id: { in: missingIds } } });
  return new Map(rows.map((r) => [r.id, fetched(r)])); // one query for everything missing
});
```

### Safe counters and read-modify-write

```ts
await counters.update("page-views", (n) => (n ?? 0) + 1); // no lost updates, even across servers with Redis
```

### Cache a function

```ts
const getUser = users.memoize(
  async (id: string) => fetched(await db.users.find(id)),
  (id) => id, // how to build the cache key
);

await getUser("42"); // first call fetches, the next ones don't
```

### Multi-tenant apps

```ts
const acme = users.forTenant("acme");
await acme.set("42", ada); // acme's "42"
await users.forTenant("globex").get("42"); // undefined — tenants can never see each other's data
```

---

## 4. Going to production

Everything above also works in production. Here's how you scale it **without touching your app code**.

### Use Redis (shared between servers)

```bash
npm i ioredis
```

```ts
import { createCache } from "@veltany/object-cache";
import { RedisAdapter } from "@veltany/object-cache/redis";

const cache = createCache({
  backend: new RedisAdapter({ url: process.env.REDIS_URL }),
});
```

### Use SQLite (no server needed, survives restarts)

Great on a single machine, or when you don't have Redis. Uses Node's built-in `node:sqlite`.

```ts
import { SQLiteAdapter } from "@veltany/object-cache/sqlite";

const cache = createCache({
  backend: new SQLiteAdapter({ path: "./.cache/app.sqlite" }),
});
```

### Use several layers at once (memory → Redis → SQLite)

Hot data answered from memory in microseconds, shared data from Redis, and a durable fallback on disk.
Reads walk down the layers and copy hits back up. If one layer has an outage, the others keep serving.

```ts
import {
  createCache,
  MemoryAdapter,
  TierOrchestrator,
} from "@veltany/object-cache";
import { RedisAdapter } from "@veltany/object-cache/redis";
import { SQLiteAdapter } from "@veltany/object-cache/sqlite";

const backend = new TierOrchestrator({
  tiers: [
    {
      name: "memory",
      role: "hot",
      adapter: new MemoryAdapter(),
      ttl: { factor: 0.1, maxTtlMs: 30_000 },
    },
    {
      name: "redis",
      role: "warm",
      adapter: new RedisAdapter({ url: process.env.REDIS_URL }),
    },
    {
      name: "disk",
      role: "cold",
      adapter: new SQLiteAdapter({ path: "./.cache/app.sqlite" }),
    },
  ],
});

const cache = createCache({ backend });
```

### The full engine (when you want everything)

`createCache` is a shortcut. When you need several namespaces, custom hooks, tuning or monitoring, use the builder:

```ts
import { cacheEngineBuilder, MemoryAdapter } from "@veltany/object-cache";

const engine = cacheEngineBuilder({
  serviceName: "my-app",
  environment: "production",
})
  .backend(new MemoryAdapter())
  .defaults({ ttlMs: 60_000 })
  .build();

await engine.start();

const users = engine.namespace({
  name: "users",
  schemaVersion: 1,
  schema: userSchema,
});
const orders = engine.namespace({
  name: "orders",
  schemaVersion: 1,
  schema: orderSchema,
});

// …on shutdown:
await engine.shutdown({ drainTimeoutMs: 5_000 });
```

> **Tip — `schemaVersion`:** bump it when the shape of your data changes. Old entries are simply ignored
> instead of breaking your app.

---

## Bring your own…

### …backend

Any store can be a backend: DynamoDB, Memcached, S3, Postgres, a local file. Implement `ICacheAdapter`
(`get`, `set`, `delete`, `getMany`, `setMany`, … plus `start`/`stop`/`health`). Adapters only move bytes around;
validation, encryption and resilience are handled for you, so every backend gets the same safety.
See the [adapter guide](./docs) and the built-in adapters for examples.

### …hooks (encryption, compression, anything)

Hooks transform data on its way in and out. Example: compress big values.

```ts
import { gzipSync, gunzipSync } from "node:zlib";
import type { ICacheHook } from "@veltany/object-cache";

const compress: ICacheHook = {
  id: "gzip",
  version: 1,
  order: 100,
  failurePolicy: "bypass",
  appliesTo: (_ctx, payload) => payload.byteLength > 1024, // only bother for bigger values
  onWrite: (payload) => ({ payload: gzipSync(payload) }),
  onRead: (payload) => gunzipSync(payload),
};

cacheEngineBuilder({ serviceName: "app", environment: "prod" })
  .backend(backend)
  .hook(compress)
  .build();
```

Hooks are remembered per entry, so you can add, remove or rotate them later without throwing your cache away.

### …schema library

See [section 3](#3-add-validation-when-you-want-it-optional). Zod is a convenience, not a requirement.

---

## Built to survive bad days

| What can go wrong                              | What happens                                                                               |
| ---------------------------------------------- | ------------------------------------------------------------------------------------------ |
| A thousand requests want the same missing item | **One** fetch; the rest share it (_single-flight_)                                         |
| Your database is slow or down                  | Timeouts, retries and a **circuit breaker** protect it; stale data can be served meanwhile |
| Redis is unreachable                           | That layer is skipped; your app keeps running on the others                                |
| A user cancels their request                   | Only that caller stops waiting; the shared work continues until nobody needs it            |
| Someone tampers with or corrupts stored data   | Every entry is **integrity-sealed**; bad entries are discarded and treated as a miss       |
| Cached data has the wrong shape                | Rejected by your schema, never handed to your code                                         |
| One customer's data leaking to another         | Tenant-scoped keys make it impossible by construction                                      |
| You deploy a new version of your data shape    | `schemaVersion` keeps old and new entries apart                                            |

<details>
<summary><b>Encrypt sensitive data at rest</b></summary>

Write an encryption hook (AES-GCM is the usual choice; bind the cache key into the authenticated data so
ciphertext can't be copied between keys), then _require_ it for sensitive namespaces:

```ts
cacheEngineBuilder({ serviceName: "app", environment: "prod" })
  .backend(backend)
  .hook(aesGcmHook)
  .safety({
    requiredHooksBySensitivity: {
      confidential: ["aes-gcm"],
      restricted: ["aes-gcm"],
    },
  })
  .build();

engine.namespace({
  name: "payments",
  schemaVersion: 1,
  schema,
  sensitivity: "restricted",
});
// If the hook is missing, the cache refuses to store the data instead of silently storing it in plain text.
```

Use `HmacIntegritySealer` to detect tampering by someone with write access to your cache backend.

</details>

## Using it with Next.js

Next.js may load the same file several times (dev hot reload, separate server/action bundles), which would
create several caches. Create the engine **once per process** and let the library handle repeat registrations:

```ts
// lib/cache.ts
import { createCache, singleton } from "@veltany/object-cache";

export const cache = singleton("app.cache", () =>
  createCache<Product>({ name: "products" }),
);
```

If you use the full engine, set `namespaceRedefinition: "replace"` in development so edited schemas hot-reload.

## Large teams: give modules a safe slice, not the whole engine

Hand each module a small, restricted, revocable capability instead of the engine itself. Modules can create
their own namespaces (and bring their own schemas) but can't touch each other's data, shut anything down, or
exceed the limits you set.

```ts
import { createCacheScope } from "@veltany/object-cache";

const billing = createCacheScope(engine, "billing", {
  maxTtlMs: 60 * 60_000,
  maxOpsPerSecond: 2_000,
  minSensitivity: "confidential",
});

initBilling(billing.cache); // only this crosses the boundary
// billing.revoke();          // pull the plug any time
```

> This is in-process isolation for code you _trust but want to contain_ — not a sandbox for hostile code.

## Know what's happening

```ts
await engine.health(); // is each layer up? how fast? are any circuit breakers open?
engine.stats(); // hits, misses, hit ratio, fallbacks, latency percentiles — per namespace and per layer

engine.on((event) => console.log(event.type), {
  types: ["fetch-failed", "breaker-transition", "tier-degraded"],
});
```

Keys are never logged in plain text (they're replaced with a short fingerprint). Plug in OpenTelemetry-style
metrics and traces through the `telemetry` option.

## Errors are predictable

Everything thrown is a `CacheError` with a stable `code` you can branch on:

```ts
import { CacheError } from "@veltany/object-cache";

try {
  await cache.set("k", bad);
} catch (e) {
  if (e instanceof CacheError && e.code === "SCHEMA_VALIDATION_FAILED") {
    /* … */
  }
}
```

By default the cache **fails open**: if the cache layer itself is broken, your app gets a miss instead of an outage.
Need the opposite (for example, data where stale or missing is unsafe)? Set `failureMode: "fail-closed"`.

---

## Quick reference

| I want to…                                | Use                                                     |
| ----------------------------------------- | ------------------------------------------------------- |
| Store / read / delete                     | `set` · `get` · `delete`                                |
| Know _why_ it was a miss (stale? absent?) | `lookup`                                                |
| Read-through with protection              | `getOrFetch` · `getOrFetchEntry`                        |
| Force a refresh                           | `refresh`                                               |
| Many keys                                 | `getMany` · `setMany` · `deleteMany` · `getOrFetchMany` |
| Atomic change                             | `update`                                                |
| Wrap a function                           | `memoize`                                               |
| Clear by label / clear everything         | `invalidateByTag` · `clear`                             |
| Per-customer data                         | `forTenant`                                             |
| Different defaults for one use            | `withDefaults`                                          |
| Different schema view of the same data    | `withSchema`                                            |

## Good to know

- **Node.js only** — no browser or Edge runtime.
- **SQLite** is synchronous and briefly blocks the event loop on each call; great as a single-machine or fallback layer, and Redis is the better _shared_ layer.
- It is a **cache**, not a database: entries can be evicted or expire, and your app must always be able to rebuild them.
- **Beta:** pin a version (`~0.1.0`) and read the changelog before upgrading.

## Help & contributing

Found a bug or have an idea? [Open an issue](https://github.com/veltany/object-cache/issues). Pull requests are welcome —
see [CONTRIBUTING.md](./CONTRIBUTING.md). Security problems: please use the private channel in [SECURITY.md](./SECURITY.md).

## License

[MIT](./LICENSE) © Veltany
