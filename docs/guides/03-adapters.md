---
title: Writing an adapter
group: Guides
---

# Writing an adapter

An adapter stores and retrieves **bytes plus a header**. Validation, encryption, retries, circuit breakers and
stampede protection are the engine's job, so every backend gets the same safety for free.

## The rules

1. Store `payload` and `header` exactly as given; never interpret them.
2. A miss is `undefined` (or absent from the returned map), never an exception.
3. Honour `ctx.signal` on every call.
4. `start()` and `stop()` must be safe to call more than once.
5. **No internal retries or circuit breakers.**
6. Be safe for concurrent calls; return fresh byte copies if you keep references.
7. Only claim capabilities you fully implement.

## Minimum surface

`ICacheAdapter`: `id`, `kind`, `capabilities`, `start`, `stop`, `health`, `get`, `getMany`, `set`, `setMany`,
`delete`, `deleteMany`, `has`, `touch`.

## Optional capabilities

Declare them in `capabilities` **and** implement the matching interface:

| Capability | Interface | Unlocks |
|---|---|---|
| `atomic` | `IAtomicAdapter` | `update()` without locks (compare-and-set), counters |
| `tags` | `ITaggableAdapter` | `invalidateByTag` without scanning |
| `scan` | `IScannableAdapter` | `clear()` per tenant, prefix deletes |
| `pubSub` | `IPubSubAdapter` | Cross-server invalidation |
| `locks` | `ILockAdapter` | Cluster-wide stampede protection |

## Testing

Cover: miss semantics, TTL, batch partial failure, abort, concurrency, and (where claimed) CAS, tags and scan.
Use the built-in adapters' tests as a template.
