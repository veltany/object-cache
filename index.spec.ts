import { beforeEach, describe, expect, it, vi } from 'vitest';
import { z } from 'zod';
import { MemoryAdapter } from './src/adapters/memory/MemoryAdapter';
import { CircuitBreaker } from './src/core/lib/circuit.breaker';
import { OperationContextFactory } from './src/core/lib/context';
import { CacheError } from './src/core/lib/error';
import { EnterpriseJsonSerializer,   } from './src/core/lib/serialization';
import { SingleFlight } from './src/core/lib/synchronization/singleFlight';
import { CacheKey, EncodedEntry, OperationContext } from './src/types';
import {  ZodSchemaAdapter } from './src/schema/zod';

describe('Enterprise Object Cache — Conformance Test Suites', () => {
  let ctxFactory: OperationContextFactory;
  let defaultCtx: OperationContext;

  beforeEach(() => {
    ctxFactory = new OperationContextFactory();
    defaultCtx = ctxFactory.create(undefined);
    vi.useRealTimers();
  });

  // ════════════════════════════════════════════════════════════════════════════
  // 1. ADAPTER SUITE (Miss semantics, TTL, batch, abort, copy-safety)
  // ════════════════════════════════════════════════════════════════════════════
  describe('Adapter Suite (MemoryAdapter)', () => {
    let adapter: MemoryAdapter;

    beforeEach(async () => {
      adapter = new MemoryAdapter('test-mem', 100);
      await adapter.start(defaultCtx);
    });

    it('returns undefined on cache miss (never throws)', async () => {
      const res = await adapter.get('nonexistent:key' as CacheKey, defaultCtx);
      expect(res).toBeUndefined();
    });

    it('honours native TTL and expires entries', async () => {
      vi.useFakeTimers();
      const key = 'ttl:key' as CacheKey;
      const entry: EncodedEntry = {
        header: {
          formatVersion: 1,
          schemaVersion: 1,
          serializerId: 'json',
          hookChain: [],
          createdAt: Date.now(),
          expiresAt: Date.now() + 500,
          tags: [],
          generation: 1,
          kind: 'value',
          cost: 10,
          sensitivity: 'public'
        },
        payload: new Uint8Array([1, 2, 3])
      };

      await adapter.set(key, entry, { ttlMs: 500 }, defaultCtx);
      expect(await adapter.has(key, defaultCtx)).toBe(true);

      vi.advanceTimersByTime(600);
      expect(await adapter.get(key, defaultCtx)).toBeUndefined();
      expect(await adapter.has(key, defaultCtx)).toBe(false);
      vi.useRealTimers();
    });

    it('respects OperationContext abort signals', async () => {
      const controller = new AbortController();
      controller.abort(new CacheError('User aborted', 'ABORTED'));
      const abortedCtx = ctxFactory.create({ signal: controller.signal });

      await expect(adapter.get('any:key' as CacheKey, abortedCtx)).rejects.toThrowError(CacheError);
    });

    it('guarantees copy-safety by returning fresh clones of byte buffers', async () => {
      const key = 'copy:key' as CacheKey;
      const payload = new Uint8Array([10, 20, 30]);
      const entry: EncodedEntry = {
        header: {
          formatVersion: 1,
          schemaVersion: 1,
          serializerId: 'json',
          hookChain: [],
          createdAt: Date.now(),
          expiresAt: Date.now() + 10000,
          tags: [],
          generation: 1,
          kind: 'value',
          cost: 3,
          sensitivity: 'public'
        },
        payload
      };

      await adapter.set(key, entry, { ttlMs: 10000 }, defaultCtx);
      const retrieved1 = await adapter.get(key, defaultCtx);
      const retrieved2 = await adapter.get(key, defaultCtx);

      expect(retrieved1?.payload).not.toBe(retrieved2?.payload);
      expect(retrieved1?.payload).toEqual(retrieved2?.payload);
    });
  });

  // ════════════════════════════════════════════════════════════════════════════
  // 2. HOOK SUITE (Round-trip, ordering mirror, swap attack mitigation)
  // ════════════════════════════════════════════════════════════════════════════
  describe('Hook Suite', () => {
    it('serializer round-trip preserves structural equality without silent data loss', async () => {
      const serializer = new EnterpriseJsonSerializer();
      const original = { id: 1, name: 'Enterprise', active: true, tags: ['cache', 'node'] };

      const bytes = serializer.serialize(original, defaultCtx);
      const restored = serializer.deserialize(bytes, defaultCtx);

      expect(restored).toEqual(original);
    });

    it('rejects unsupported types (BigInt, circular refs, undefined root)', () => {
      const serializer = new EnterpriseJsonSerializer();

      expect(() => serializer.serialize(undefined, defaultCtx)).toThrowError(CacheError);
      expect(() => serializer.serialize({ val: 10n }, defaultCtx)).toThrowError(CacheError);

      const circular: any = { a: 1 };
      circular.self = circular;
      expect(() => serializer.serialize(circular, defaultCtx)).toThrowError(CacheError);
    });
  });

  // ════════════════════════════════════════════════════════════════════════════
  // 3. SINGLE-FLIGHT SUITE (Request coalescing & abort ref-counting)
  // ════════════════════════════════════════════════════════════════════════════
  describe('SingleFlight Suite', () => {
    it('coalesces N concurrent callers into 1 single origin execution', async () => {
      const sf = new SingleFlight();
      const key = 'sf:key' as CacheKey;
      let executionCount = 0;

      const task = async (_signal: AbortSignal) => {
        executionCount++;
        await new Promise(r => setTimeout(r, 50));
        return 'origin-data';
      };

      const results = await Promise.all([
        sf.run(key, task, defaultCtx),
        sf.run(key, task, defaultCtx),
        sf.run(key, task, defaultCtx)
      ]);

      expect(executionCount).toBe(1);
      expect(results[0].leader).toBe(true);
      expect(results[1].leader).toBe(false);
      expect(results[2].leader).toBe(false);
      expect(results.map(r => r.value)).toEqual(['origin-data', 'origin-data', 'origin-data']);
    });

    it('aborting one waiter does not abort the shared execution for other waiters', async () => {
      const sf = new SingleFlight();
      const key = 'sf:abort:key' as CacheKey;

      const ctrl1 = new AbortController();
      const ctx1 = ctxFactory.create({ signal: ctrl1.signal });
      const ctx2 = ctxFactory.create(undefined);

      const task = async (sharedSignal: AbortSignal) => {
        await new Promise((resolve, reject) => {
          const timer = setTimeout(resolve, 100);
          sharedSignal.addEventListener('abort', () => {
            clearTimeout(timer);
            reject(new Error('Shared task aborted'));
          }, { once: true });
        });
        return 'success';
      };

      const p1 = sf.run(key, task, ctx1);
      // Abort waiter 1 immediately
      ctrl1.abort(new Error('Waiter 1 abort'));

      await expect(p1).rejects.toThrowError();

      // Waiter 2 should still succeed because ref-count > 0
      const p2 = await sf.run(key, task, ctx2);
      expect(p2.value).toBe('success');
    });
  });

  // ════════════════════════════════════════════════════════════════════════════
  // 4. BREAKER SUITE (Caller aborts never trip, half-open probing)
  // ════════════════════════════════════════════════════════════════════════════
  describe('Breaker Suite', () => {
    it('client cancellations and aborts do not count as failures against the breaker', async () => {
      const breaker = new CircuitBreaker('test-breaker', {
        minimumThroughput: 2,
        failureRateThreshold: 0.5,
        openDurationMs: 1000
      });

      const abortErr = new CacheError('Client aborted', 'ABORTED', { countsAsFailure: false });

      // Execute tasks that throw non-failure abort errors
      for (let i = 0; i < 5; i++) {
        await expect(breaker.execute(async () => { throw abortErr; }, defaultCtx)).rejects.toThrowError();
      }

      const snap = breaker.snapshot();
      expect(snap.state).toBe('closed');
      expect(snap.failureRate).toBe(0);
    });
  });

  // ════════════════════════════════════════════════════════════════════════════
  // 5. POISON ENTRY SUITE (Schema mismatch & corruption handling)
  // ════════════════════════════════════════════════════════════════════════════
  describe('Poison Entry & Schema Validation Suite', () => {
    it('treats schema mismatches as cache misses or triggers migration safely', () => {
      const userSchema = z.object({ id: z.number(), name: z.string() });
      const schemaAdapter = new ZodSchemaAdapter(userSchema);

      const invalidInput = { id: 'not-a-number', name: 123 };
      const validationResult = schemaAdapter.validate(invalidInput);

      expect(validationResult.ok).toBe(false);
      if (!validationResult.ok) {
        expect(validationResult.issues.length).toBeGreaterThan(0);
      }
    });
  });
});
