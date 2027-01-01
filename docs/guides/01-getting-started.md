---
title: Getting started
group: Guides
---

# Getting started

## Install

```bash
npm i @veltany/object-cache
```

Node.js 20.3 or newer. ESM package (Node 22+ can also `require()` it).

## Three lines

```ts
import { createCache } from "@veltany/object-cache";
const cache = createCache<User>();
await cache.set("user:42", { name: "Ada" });
const user = await cache.get("user:42");
```

## The five words you need

| Word | Meaning |
|---|---|
| **Namespace** | A typed "table": one value type, one key space (for example `users`). |
| **Adapter** | Where data actually lives: memory, Redis, SQLite, or your own. |
| **Tier** | Several adapters stacked (memory → Redis → disk); reads walk down, hits are copied back up. |
| **Hook** | A transform on the way in/out: compression, encryption, … |
| **Schema** | Optional runtime validation of cached data (Zod or anything that can answer "is this valid?"). |

## The one method to learn first: `getOrFetch`

```ts
const user = await cache.getOrFetch(
  "user:42",
  async () => fetched(await db.users.find("42")),
  { ttlMs: 60_000 },
);
```

If the cache has it, you get it. If not, your function runs **once** (even if 1,000 requests ask at the same time),
the result is stored, and everyone shares it. Return `notFound()` when the thing doesn't exist.

## Where next

- Browse the API reference in the sidebar — start with the `ITypedCache` interface.
- [Using it with Next.js](./02-nextjs.md)
- [Writing an adapter](./03-adapters.md) · [Writing a hook](./04-hooks.md)
