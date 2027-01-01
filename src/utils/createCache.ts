// src/utils/createCache.ts

import { createCacheEngine, type CacheEngine } from './../index';
import { MemoryAdapter } from './../adapters/memory/MemoryAdapter';
import type { ICacheAdapter, ISchema, ITierOrchestrator, ITypedCache } from './../types';

export interface CreateCacheOptions<T> {
  /** Namespace name (your keys live here). Default `'default'`. */
  readonly name?: string;
  /** Default time-to-live for entries. Default 60 seconds. */
  readonly ttlMs?: number;
  /** Optional runtime validation (Zod adapter, your own `ISchema`, …). Omit for plain TypeScript typing. */
  readonly schema?: ISchema<T>;
  /** Where data lives. Default: in-memory. Pass Redis, SQLite, a `TierOrchestrator`, or your own adapter. */
  readonly backend?: ICacheAdapter | ITierOrchestrator;
  /** Bump when the shape of `T` changes. Default 1. */
  readonly schemaVersion?: number;
  readonly serviceName?: string;
  readonly environment?: string;
}

/** A ready-to-use cache handle; `.engine` is there when you need stats, health, events or shutdown. */
export type CreatedCache<T> = ITypedCache<T> & { readonly engine: CacheEngine };

/**
 * The shortest path to a production-grade cache: one call, no `start()`, no builder.
 * The engine starts itself on first use.
 *
 * @example
 * ```ts
 * const cache = createCache<User>();
 * await cache.set('user:42', { name: 'Ada' });
 * const user = await cache.get('user:42');
 * ```
 */
export function createCache<T = unknown>(options: CreateCacheOptions<T> = {}): CreatedCache<T> {
  const engine = createCacheEngine({
    serviceName: options.serviceName ?? 'app',
    environment: options.environment ?? process.env.NODE_ENV ?? 'development',
    backend: options.backend ?? new MemoryAdapter(),
    defaults: { ttlMs: options.ttlMs ?? 60_000 },
    autoStart: true,
  });
  const handle = engine.namespace<T>({
    name: options.name ?? 'default',
    schemaVersion: options.schemaVersion ?? 1,
    // No schema given ⇒ accept anything (compile-time typing only).
    schema: options.schema ?? { validate: (input) => ({ ok: true, value: input as T }) },
  });
  return Object.assign(handle, { engine });
}
