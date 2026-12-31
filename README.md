# @veltany/object-cache

Type-safe, production-minded object cache for Node.js — pluggable adapters, multi-tier caching,
stampede protection, resilience, and cluster-wide invalidation.

> **Status: beta (0.x).** The API may change between minor versions until 1.0.

## Install

```bash
npm i @veltany/object-cache
npm i ioredis   # only if you use the Redis adapter
```

Requires Node.js ≥ 20.3. ESM package (Node ≥ 22 can `require()` it).

## Quick start

```ts
import {
  cacheEngineBuilder,
  MemoryAdapter,
  fetched,
} from "@veltany/object-cache";
import { SchemaAdapter } from "@veltany/object-cache/zod";
import { z } from "zod";

const engine = cacheEngineBuilder({
  serviceName: "my-app",
  environment: "prod",
})
  .backend(new MemoryAdapter())
  .defaults({ ttlMs: 60_000 })
  .build();
await engine.start();

const users = engine.namespace({
  name: "users",
  schemaVersion: 1,
  schema: new SchemaAdapter(z.object({ id: z.string(), name: z.string() })),
});

// read-through: one origin call even under concurrency
const user = await users.getOrFetch(
  "42",
  async () => fetched(await db.users.find("42")),
  { ttlMs: 30_000 },
);
```

## Features

- **Typed namespaces** with runtime schema validation and schema versioning
- **Adapters:** memory, Redis (standalone/Cluster), SQLite (`node:sqlite` or better-sqlite3), or your own
- **Multi-tier:** L1 → L2 → L3 with promotion, write-through/behind/around, per-tier breakers
- **Resilience:** single-flight, circuit breakers, retries, timeouts, stale-while-revalidate, stale-if-error, negative caching
- **Data safety:** envelope integrity seals, encryption/compression hooks, tenant isolation, poison-entry quarantine
- **Distributed invalidation:** tag/namespace epochs + invalidation bus
- **Scoped capabilities:** hand modules a restricted, revocable cache factory instead of the engine
- **Observability:** metrics, traces, redacted events, in-process stats

## Documentation

See [`docs/`](./docs) — concepts, adapter authoring guide, Next.js recipe.

## Limitations

- Node.js only (no browser/Edge runtime).
- SQLite access is synchronous and briefly blocks the event loop; Redis is the better shared tier.
- `createCacheScope` is in-process isolation, not a sandbox for hostile code.

## License

[MIT](./LICENSE)
