# Contributing to @veltany/object-cache

Thanks for helping make this better! Bug reports, docs fixes, new adapters, hooks and ideas are all welcome.
You don't need to read this whole page before opening an issue — it's here to answer questions when you have them.

**In a hurry?** Fork → `npm ci` → change something → `npm run typecheck && npm test` → `npx changeset` → open a PR.

## Ways to contribute

- **Report a bug** — open an [issue](https://github.com/veltany/object-cache/issues) with a minimal reproduction
  (Node version, adapter, a few lines of code, what you expected vs. what happened).
- **Suggest a feature** — open an issue first and describe the problem you're solving. For anything that changes the
  public API, let's agree on the shape before you write code.
- **Improve the docs** — typo fixes and clearer wording can go straight to a pull request.
- **Write an adapter or a hook** — see [Writing an adapter](#writing-an-adapter) and [Writing a hook](#writing-a-hook).
- **Report a security problem** — please **don't** open a public issue. Follow [SECURITY.md](./SECURITY.md).

Be kind and constructive. We follow the [Contributor Covenant](https://www.contributor-covenant.org/version/2/1/code_of_conduct/).
Conduct concerns can be reported privately through a GitHub security advisory.

## Getting set up

You need **Node.js 22 or newer** for development (the package itself supports Node 20.3+, but `node:sqlite` tests and
the tooling want 22+) and npm.

```bash
git clone https://github.com/veltany/object-cache.git
cd object-cache
npm ci
npm run typecheck && npm test      # should be green before you change anything
```

| Command | What it does |
|---|---|
| `npm run dev` | Rebuild on change |
| `npm run typecheck` | Strict TypeScript check (includes tests) |
| `npm test` | Unit tests — fast, no external services |
| `npm run test:integration` | Integration tests (need Redis, see below) |
| `npm run build` | Production build into `dist/` |
| `npm run check:package` | Validates the published package (`publint` + `attw`) |
| `npx typedoc` | Generates the API reference (configured in `typedoc.json`) |
| `npx changeset` | Describe your change for the changelog |

### Integration tests need Redis

```bash
docker run --rm -p 6379:6379 redis:7-alpine
REDIS_URL=redis://localhost:6379 npm run test:integration
```

CI runs these against a Redis service container. SQLite tests should cover `node:sqlite` and, where available,
`better-sqlite3`.

## Where things live

```text
src/
├── index.ts                     # public entry point — what's exported here is the public API
├── types/
│   ├── shared.types.ts          # ★ the contracts (adapters, hooks, schemas, engine, handles) — source of truth
│   ├── engine.types.ts          #   engine-side extensions and internals
│   ├── module.scope.types.ts    #   scoped-capability types (createCacheScope)
│   └── index.ts
├── core/
│   ├── CacheEngine.ts           # engine, builder, factories, lifecycle
│   ├── TypedCache.ts            # the namespace handle consumers use (get/set/getOrFetch/…)
│   └── lib/
│       ├── scoped-cache.ts      # createCacheScope: restricted, revocable capability
│       ├── tier-orchestrator.ts # multi-tier (L1 → L2 → L3) composite adapter
│       ├── entry-codec/         # serialize → hooks → integrity seal, and the reverse
│       ├── serialization/       # serializer registry, JSON serializer, schema helpers
│       ├── integrity/           # SHA-256 / HMAC sealers
│       ├── keys/                # key strategy + key redactor
│       ├── circuit.breaker/     # breakers, retry, timeouts, resilience executor
│       ├── synchronization/     # single-flight, keyed mutex, fenced leases, distributed lock
│       ├── epochs/              # lazy tag/namespace invalidation
│       ├── distributed/         # invalidation coordinator (bus + reconciliation)
│       ├── telemetry/           # metrics, events, stats, instrumentation
│       ├── runtime.execution/   # clock, random, scheduler, CPU offloader
│       ├── guards/              # adapter capability detection
│       ├── context.ts           # operation context (abort signals, deadlines)
│       ├── error.ts             # CacheError
│       └── utils/               # shared helpers (entry wire format, misc)
├── adapters/
│   ├── memory/                  # MemoryAdapter
│   ├── redis/                   # RedisAdapter   → published as  @veltany/object-cache/redis
│   └── sqlite/                  # SQLiteAdapter  → published as  @veltany/object-cache/sqlite
├── hooks/
│   ├── HookRegistry.ts          # registers hooks, resolves them by id + version
│   ├── index.ts
│   └── compression/             # built-in compression hook
├── schema/
│   └── zod.ts                   # optional Zod bridge → @veltany/object-cache/zod
└── utils/
    ├── createCache.ts           # the 3-line `createCache()` helper
    └── generateCacheKey.ts
```

Each optional integration (Redis, SQLite, Zod) has its **own entry point** (see `tsup.config.ts`), so users only pay
for what they import.

Start with `src/types/shared.types.ts`: it documents the architecture, the design decisions and the rules every
implementation must follow. If code and contract disagree, the contract wins (or the contract needs a discussion —
open an issue).

**Where should my change go?**

| I want to… | Touch |
|---|---|
| Fix/extend what users call (`get`, `getOrFetch`, …) | `core/TypedCache.ts` |
| Change engine setup, lifecycle or config | `core/CacheEngine.ts` |
| Add a storage backend | `adapters/<name>/` |
| Add a data transform (encrypt, compress, …) | `hooks/<name>/` |
| Change resilience (breakers, retries, single-flight) | `core/lib/circuit.breaker/`, `core/lib/synchronization/` |
| Change tiering behaviour | `core/lib/tier-orchestrator.ts` |
| Change invalidation | `core/lib/epochs/`, `core/lib/distributed/` |
| Change the public contracts | `types/shared.types.ts` (discuss first) |

## Ground rules for code

- **TypeScript strict.** No `any` in public APIs; prefer `unknown` + narrowing. `// @ts-ignore` needs a comment explaining why.
- **No path aliases.** Use relative imports (aliases don't resolve for people who install the package).
- **Document public APIs with TSDoc:** what it does, what it guarantees, what it throws.
- **Errors:** throw `CacheError` with a stable `code`; never a bare `Error` across the public boundary. Messages must
  not contain cached values or raw keys.
- **Never log or emit raw keys or values.** Use the redactor.
- **Honour `AbortSignal`** in anything that does I/O, and never treat a *caller's* abort as an origin failure.
- **No new runtime dependencies in the core.** The core has zero dependencies; integrations are optional peer
  dependencies behind their own entry point.
- **Don't duplicate shared helpers.** If two adapters need the same code (for example the entry wire format), it lives in
  `core/lib/utils/` and is imported from there.
- Keep functions small and behaviour explicit. Comments explain *why*, not *what*.

## Writing an adapter

An adapter only stores and retrieves **bytes plus a header**. Everything else (validation, encryption, retries,
breakers, stampede protection) is the engine's job. Follow the rules in the `ICacheAdapter` docs — in short:

1. Store `payload` and `header` exactly as given; never interpret them.
2. A miss is `undefined` (or absent from the map), never an exception.
3. Honour `ctx.signal` on every call.
4. `start()` and `stop()` must be safe to call more than once.
5. **No internal retries or circuit breakers.**
6. Be safe for concurrent calls, and return fresh byte copies if you keep references.
7. Only claim capabilities (`atomic`, `tags`, `scan`, `pubSub`, `locks`) you fully implement.

Put it in `src/adapters/<name>/`, give it its own entry point if it needs a client library, and declare that library as
an **optional peer dependency**. Document its limitations in its TSDoc. A shared adapter conformance suite is planned
(`src/testing/`); until it lands, new adapters must ship tests covering every rule above — miss semantics, TTL, batch
partial failure, abort, concurrency and (where claimed) CAS, tags and scan.

## Writing a hook

Hooks are byte-level transforms that run between serialization and the adapter (encryption, compression, …). They live
in `src/hooks/<name>/`; the built-in compression hook in `hooks/compression/` is the reference to copy from. Hooks are
registered with the builder (`.hook(myHook)`) and resolved by `HookRegistry`.

Rules (details in the `ICacheHook` docs):

- **`id` + `version` are forever.** Each entry records which hooks (and versions) wrote it, so old entries must stay
  decodable. Bump `version` for any incompatible change and keep the old version registered.
- **`order` decides sequence:** compression (~100) runs before encryption (~200), because ciphertext doesn't compress.
- **`failurePolicy`:** security hooks (encryption, integrity) **must** be `'fail-closed'`; optimisation hooks may
  be `'bypass'`.
- **Bind encryption to the cache key** (for example as AES-GCM additional authenticated data) so ciphertext can't be
  copied between keys.
- **Never mutate the input buffer**, and never put secrets in the `params` a hook records in the entry header.
- Use `appliesTo` to skip work that isn't worth it (for example tiny payloads).
- Test the round trip, wrong-key and tampered-data behaviour, and decoding of entries written by an older `version`.

## Tests

- Every bug fix needs a test that fails without the fix.
- Every feature needs tests for the happy path **and** the failure paths (timeouts, aborts, backend down, corrupt data).
- Test concurrency behaviour (single-flight, CAS, locks) with real concurrent calls, not mocks.
- Avoid real sleeps; use fake timers or the injectable clock.
- Unit tests are `*.test.ts` next to the code; integration tests are `*.int.test.ts`.

## Making a change

1. **Fork** and branch from `main` (`fix/…`, `feat/…`, `docs/…`).
2. Make your change, with tests and docs.
3. Run `npm run typecheck && npm test && npm run build`.
4. **Add a changeset** if users will notice the change: `npx changeset`. Pick `patch` (bug fix) or `minor` (new
   feature — while we're in 0.x it may also carry small breaking changes) and write one plain sentence. Docs-, test- and
   CI-only changes don't need one. Don't edit `CHANGELOG.md` by hand; the release process writes it.
5. Commit with a clear message ([Conventional Commits](https://www.conventionalcommits.org/) are welcome, not required).
6. Open a pull request against `main`.

### Pull request checklist

- [ ] Typecheck, unit tests and build pass locally
- [ ] Tests added or updated (including failure paths)
- [ ] TSDoc / README / docs updated for any public change
- [ ] Changeset added (if user-visible)
- [ ] No new runtime dependency in the core; no duplicated helpers
- [ ] No raw keys or values in logs, errors or telemetry
- [ ] Breaking change? Called out clearly in the description

Small, focused PRs get reviewed fastest. Maintainers may ask for changes — that's normal and not a judgement on you.
Please allow a few days for a first response.

## Design changes and public API

The public API is what `src/index.ts` and the documented subpaths (`/redis`, `/sqlite`, `/zod`) export. While we're in
**0.x**, minor versions may include breaking changes (always listed in the changelog). Changes to the contracts in
`shared.types.ts` — adapters, hooks, schemas, engine config — deserve an issue first, because they affect everyone who
wrote an adapter or hook.

## Releases (maintainers)

Releases are automated with [Changesets](https://github.com/changesets/changesets) and GitHub Actions:

1. Merged PRs with changesets make the release workflow open (or update) a **"Version Packages"** PR.
2. Merging that PR publishes to npm via **trusted publishing (OIDC)** with provenance — no tokens are stored.
3. Pre-releases use `npx changeset pre enter beta` and publish under the `beta` dist-tag.

Before merging a release PR, check `npm run check:package` and `npm pack --dry-run` for unexpected files.

## License

By contributing, you agree that your contributions are licensed under the project's [MIT License](./LICENSE).
