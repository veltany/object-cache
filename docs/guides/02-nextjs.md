---
title: Using it with Next.js
group: Guides
---

# Using it with Next.js

Next.js may evaluate the same module several times in one process: once per server layer (server components,
route handlers, server actions) and again on every hot reload. Two things keep your cache healthy.

## 1. Create the cache once per process

```ts
// lib/cache.ts
import { createCache, singleton } from "@veltany/object-cache";

export const cache = singleton("app.cache", () => createCache<Product>({ name: "products" }));
```

`singleton` stores the value on `globalThis`, so every copy of the module shares the same cache.

## 2. Let namespaces be registered more than once

When you use the full engine, repeated registration of the same namespace is expected in development:

```ts
cacheEngineBuilder({ serviceName: "web", environment: process.env.NODE_ENV! })
  // …
  .build();
// engine config: namespaceRedefinition: process.env.NODE_ENV === "production" ? "reuse" : "replace"
```

- `reuse` (default): an equivalent definition returns the existing handle.
- `replace`: always hot-swaps the definition, so edited schemas take effect without a restart.

## Good to know

- Use the Node.js runtime (`export const runtime = "nodejs"`); the Edge runtime is not supported.
- Rendering a page "statically" at build time runs your cache code at build time. Mark cache-dependent routes
  with `export const dynamic = "force-dynamic"` when that's not what you want.
- If you use `node:sqlite`, keep it external to the bundler; the library already hides the import from webpack/Turbopack.
