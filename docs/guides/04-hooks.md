---
title: Writing a hook
group: Guides
---

# Writing a hook

Hooks transform bytes between serialization and the adapter: compression, encryption, anything reversible.

```ts
import { gzipSync, gunzipSync } from "node:zlib";
import type { ICacheHook } from "@veltany/object-cache";

export const compress: ICacheHook = {
  id: "gzip",
  version: 1,
  order: 100,                 // lower runs first on write, last on read
  failurePolicy: "bypass",    // optimisation: store as-is if it fails
  appliesTo: (_ctx, payload) => payload.byteLength > 1024,
  onWrite: (payload) => ({ payload: gzipSync(payload) }),
  onRead: (payload) => gunzipSync(payload),
};
```

Register it with the builder: `cacheEngineBuilder({...}).hook(compress)`.

## The rules

- **`id` + `version` are forever.** Each entry records which hooks wrote it. Bump `version` for incompatible changes
  and keep older versions registered so old entries stay readable.
- **Order:** compression (~100) before encryption (~200); ciphertext doesn't compress.
- **Security hooks are `fail-closed`.** If encryption fails, nothing is stored.
- **Bind encryption to the cache key** (for example as AES-GCM additional authenticated data) so ciphertext can't be
  copied from one key to another.
- Never mutate the input buffer; never put secrets in the `params` a hook records in the entry header.

## Requiring a hook

```ts
.safety({ requiredHooksBySensitivity: { restricted: ["aes-gcm"] } })
```

Namespaces declared `sensitivity: "restricted"` then refuse to register (and to write) without that hook.
