/**
 * @packageDocumentation
 *
 * # Enterprise Object Cache Engine — Architectural Blueprint
 *
 * **This file is a DESIGN, not an implementation.** It contains only contracts
 * (interfaces, types, declared factories) and the rules every implementation
 * must obey. Nothing here executes.
 *
 * ## 1. Architecture at a glance
 *
 * ```text
 *  ┌────────────────────────────── Consumer code ───────────────────────────────┐
 *  │   ITypedCache<T>  (namespace-bound, schema-validated, strongly typed)       │
 *  └───────────────────────────────────┬─────────────────────────────────────────┘
 *                                      │
 *  ┌───────────────────────────────────▼─────────────────────────────────────────┐
 *  │ ICacheEngine  — the CONTROLLER (only layer consumers touch)                  │
 *  │                                                                              │
 *  │  KeyStrategy → Schema → Serializer → Hook chain → Resilience → Sync → Tier   │
 *  │       │            │         │            │            │         │      │    │
 *  │   tenant-safe   type-safe   bytes     compress/      breaker/   single-  L1/L2 │
 *  │   physical key  validation  codec     encrypt/HMAC   retry/     flight/        │
 *  │                                                      timeout    locks          │
 *  │  Cross-cutting: Telemetry · Fallback · Eviction/Invalidation · Runtime        │
 *  └───────────────────────────────────┬─────────────────────────────────────────┘
 *                                      │  EncodedEntry (bytes + header ONLY)
 *  ┌───────────────────────────────────▼─────────────────────────────────────────┐
 *  │ ICacheAdapter  — the STRATEGY (Memory · Redis · Memcached · S3 · SQL · ...)  │
 *  │ ITierOrchestrator — a COMPOSITE adapter: L1 ▸ L2 ▸ L3 with tier policies     │
 *  └──────────────────────────────────────────────────────────────────────────────┘
 * ```
 *
 * ## 2. Core design decisions (ADR summary)
 *
 * | # | Decision | Rationale |
 * |---|----------|-----------|
 * | 1 | **Adapters are dumb, byte-level, and typed-agnostic.** They never see `T`. | Serialization, validation, encryption belong to the engine so *every* backend gets identical safety guarantees. Adapters stay tiny and swappable. |
 * | 2 | **Engine = controller; adapter = strategy; tiering = composite adapter.** | Adapter pattern keeps backends replaceable; `ITierOrchestrator extends ICacheAdapter` means a hybrid cache is just another adapter. |
 * | 3 | **Every stored value is wrapped in a self-describing envelope** (`EntryHeader`). | Reads can always decode old data after config changes (key rotation, new serializer, schema bump). |
 * | 4 | **Hooks are ordered byte transforms recorded in the header.** | Encryption/compression can be added, rotated or removed without invalidating the whole cache. |
 * | 5 | **Concurrency is modelled at three scopes**: in-process (single-flight, keyed mutex), cross-process (CAS / generations), cluster (fenced distributed locks). | JavaScript is single-threaded per isolate, but real deployments have worker_threads, cluster forks and many pods. "Thread-safe" means *race-free across all three*. |
 * | 6 | **Caller aborts ≠ origin failure.** Breakers only count genuine origin faults. | Prevents impatient clients from tripping circuits that protect shared origins. |
 * | 7 | **Cache failures degrade, they don't cascade.** Default `fail-open` with stale-if-error. | A cache is an optimisation; an outage of it must not become an outage of the product. |
 * | 8 | **Invalidation is first-class and distributed** (bus + epochs + reconciliation). | Local L1 caches on N nodes are the #1 source of stale-data incidents. |
 * | 9 | **Everything observable, nothing leaks.** Keys are redacted, cardinality is bounded. | Telemetry must be safe to ship to third-party vendors. |
 *
 * ## 3. Canonical request paths
 *
 * **Read path (`getOrFetch`)**
 * ```text
 *  build key → [tier L1 read] hit & fresh ───────────────────────────► decode → return
 *                 │ miss/stale                                           ▲
 *                 ▼                                                      │ promote
 *              [tier L2 read] hit ───────────────────────────────────────┘
 *                 │ miss
 *                 ▼
 *   single-flight(key) ─ leader? ──► breaker(origin) ► retry ► timeout ► fetcher(signal)
 *        │  follower: await leader (ref-counted abort)        │ error
 *        ▼                                                    ▼
 *   validate ► serialize ► hooks.onWrite ► tiers.write     fallback (stale-if-error / default / throw)
 * ```
 *
 * **Write path (`set`)**
 * ```text
 *  validate(schema) → serialize → hooks.onWrite (asc priority) → seal header (integrity)
 *      → resilience(adapter) → tier write policy (through/back/around) → publish invalidation
 * ```
 *
 * **Decode path** is the exact reverse: verify integrity → `hooks.onRead` (desc priority,
 * resolved from the *header's* hook chain) → deserialize → schema migrate/validate.
 * Any failure on this path = **poison entry** → quarantine (delete + event) and treat as a miss.
 */
export {};
// ════════════════════════════════════════════════════════════════════════════
// §17  IMPLEMENTATION GUIDE  (conformance checklist — comments only)
// ════════════════════════════════════════════════════════════════════════════
//
// SUGGESTED BUILD ORDER (each step independently testable)
//   1. Primitives, errors, OperationContext (signal merging), IClock/IRandom.
//   2. Envelope codec + integrity seal + ISerializer(JSON) + ISchema bridge.
//   3. IKeyStrategy + IKeyRedactor.
//   4. In-memory ICacheAdapter + IEvictableAdapter (LRU → W-TinyLFU) — gives you L1 & a test double.
//   5. Hook pipeline (compression → AES-GCM w/ key-bound AAD → HMAC) with header-recorded chain.
//   6. ISingleFlight (ref-counted abort) + IKeyedMutex.
//   7. ICircuitBreaker + IRetryPolicy + IBulkhead composed in IResilienceExecutor.
//   8. ITypedCache core ops (get/set/delete/has) then batch, then getOrFetch (+SWR, XFetch, negative cache).
//   9. Redis ICacheAdapter implementing Atomic/PubSub/Lock/Taggable capabilities.
//  10. ITierOrchestrator (sequential read + write-through first, others later).
//  11. IInvalidationBus + IEpochStore + IDistributedEvictionCoordinator (+ reconciliation).
//  12. Telemetry bindings (OpenTelemetry) and the in-process stats aggregator.
//  13. ICacheEngineBuilder with startup policy validation.
//
// CONFORMANCE TEST SUITES (ship these with the interfaces)
//   • Adapter suite   : miss semantics, TTL, batch partial failure, abort, concurrency, copy-safety.
//   • Hook suite      : round-trip, ordering mirror, key-binding (swap attack fails), rotation decode.
//   • Single-flight   : N callers → 1 execution; abort one ≠ abort all; abort all → origin aborted.
//   • Breaker suite   : caller aborts never trip; half-open probing; jittered reopen.
//   • Tier suite      : promotion rules, skip open-circuit tier, write-behind overflow, exclusive mode.
//   • Chaos           : lost invalidation message → epoch reconciliation converges within bound.
//   • Poison          : corrupt bytes / wrong key / schema mismatch → quarantine + miss, never a throw.
//
// NON-GOALS (deliberately out of scope for the engine)
//   • Being a database (no queries, no transactions across keys).
//   • Strong cross-node consistency by default (opt-in via ConsistencyModel 'strong' + bypass-local).
//   • Backend-specific tuning (belongs inside adapters).
//# sourceMappingURL=new-types.js.map