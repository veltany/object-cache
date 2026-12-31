import { CacheError } from "./../error";
/**
 * Enterprise-grade production implementation of `ICircuitBreaker`.
 *
 * Implements sliding-window failure rate tracking, slow-call monitoring,
 * state transitions (`closed` ⇄ `open` ⇄ `half-open`), jittered recovery timeouts,
 * and half-open probe concurrency controls.
 *
 * @public
 */
export class CircuitBreaker {
    name;
    _state = 'closed';
    config;
    calls = [];
    openedAt;
    nextProbeAt;
    halfOpenActiveProbes = 0;
    halfOpenProbeSuccesses = 0;
    stateChangeListeners = new Set();
    constructor(name, config) {
        this.name = name;
        this.config = {
            window: config?.window ?? { type: 'count', size: 100 },
            minimumThroughput: config?.minimumThroughput ?? 10,
            failureRateThreshold: config?.failureRateThreshold ?? 0.5,
            slowCallRateThreshold: config?.slowCallRateThreshold,
            slowCallDurationMs: config?.slowCallDurationMs ?? 1000,
            openDurationMs: config?.openDurationMs ?? 30000,
            openJitterRatio: config?.openJitterRatio ?? 0.2,
            halfOpenMaxProbes: config?.halfOpenMaxProbes ?? 5,
            isFailure: config?.isFailure ?? ((err) => {
                if (err instanceof CacheError) {
                    return err.countsAsFailure;
                }
                return true;
            })
        };
    }
    get state() {
        this.evaluateStateTransition();
        return this._state;
    }
    /**
     * Executes a protected task through the circuit breaker.
     */
    async execute(fn, ctx) {
        this.evaluateStateTransition();
        if (this._state === 'open') {
            throw new CacheError(`Circuit breaker '${this.name}' is OPEN. Request rejected fast.`, "CIRCUIT_OPEN", { retryable: true, countsAsFailure: false });
        }
        if (this._state === 'half-open') {
            if (this.halfOpenActiveProbes >= this.config.halfOpenMaxProbes) {
                throw new CacheError(`Circuit breaker '${this.name}' (half-open) bulkhead probe limit reached`, "BULKHEAD_REJECTED", { retryable: true, countsAsFailure: false });
            }
            this.halfOpenActiveProbes++;
        }
        const startTime = Date.now();
        const startMono = performance.now();
        // Create a combined abort signal for task execution
        const controller = new AbortController();
        const abortListener = () => controller.abort(ctx.signal.reason);
        ctx.signal.addEventListener('abort', abortListener, { once: true });
        try {
            const result = await fn(controller.signal);
            const duration = performance.now() - startMono;
            this.recordResult(startTime, duration, true);
            if (this._state === 'half-open') {
                this.halfOpenActiveProbes--;
                this.halfOpenProbeSuccesses++;
                if (this.halfOpenProbeSuccesses >= this.config.halfOpenMaxProbes) {
                    this.transitionTo('closed');
                }
            }
            return result;
        }
        catch (err) {
            const duration = performance.now() - startMono;
            const isFailure = this.config.isFailure(err);
            if (isFailure) {
                this.recordResult(startTime, duration, false);
                if (this._state === 'half-open') {
                    this.halfOpenActiveProbes--;
                    this.transitionTo('open');
                }
            }
            else if (this._state === 'half-open') {
                this.halfOpenActiveProbes--;
            }
            throw err;
        }
        finally {
            ctx.signal.removeEventListener('abort', abortListener);
        }
    }
    /**
     * Returns a point-in-time telemetry snapshot of the circuit breaker.
     */
    snapshot() {
        this.evaluateStateTransition();
        const now = Date.now();
        this.pruneWindow(now);
        const total = this.calls.length;
        let failures = 0;
        let slowCalls = 0;
        for (const call of this.calls) {
            if (!call.success)
                failures++;
            if (this.config.slowCallDurationMs && call.duration >= this.config.slowCallDurationMs) {
                slowCalls++;
            }
        }
        const failureRate = total > 0 ? failures / total : 0;
        const slowCallRate = total > 0 ? slowCalls / total : 0;
        return {
            name: this.name,
            state: this._state,
            failureRate,
            slowCallRate,
            callsInWindow: total,
            openedAt: this.openedAt,
            nextProbeAt: this.nextProbeAt
        };
    }
    forceOpen(reason) {
        this.transitionTo('open');
    }
    reset() {
        this.calls = [];
        this.openedAt = undefined;
        this.nextProbeAt = undefined;
        this.halfOpenActiveProbes = 0;
        this.halfOpenProbeSuccesses = 0;
        this.transitionTo('closed');
    }
    onStateChange(listener) {
        this.stateChangeListeners.add(listener);
        return () => {
            this.stateChangeListeners.delete(listener);
        };
    }
    transitionTo(newState) {
        if (this._state === newState)
            return;
        const oldState = this._state;
        this._state = newState;
        const now = Date.now();
        if (newState === 'open') {
            this.openedAt = now;
            const jitter = this.config.openDurationMs * (this.config.openJitterRatio ?? 0.2) * (Math.random() * 2 - 1);
            const openDuration = Math.max(100, this.config.openDurationMs + jitter);
            this.nextProbeAt = now + openDuration;
            this.halfOpenProbeSuccesses = 0;
        }
        else if (newState === 'half-open') {
            this.halfOpenActiveProbes = 0;
            this.halfOpenProbeSuccesses = 0;
        }
        else if (newState === 'closed') {
            this.openedAt = undefined;
            this.nextProbeAt = undefined;
            this.halfOpenActiveProbes = 0;
            this.halfOpenProbeSuccesses = 0;
            this.calls = [];
        }
        const snap = this.snapshot();
        for (const listener of this.stateChangeListeners) {
            listener(oldState, newState, snap);
        }
    }
    evaluateStateTransition() {
        if (this._state === 'open' && this.nextProbeAt !== undefined) {
            if (Date.now() >= this.nextProbeAt) {
                this.transitionTo('half-open');
            }
        }
    }
    recordResult(timestamp, duration, success) {
        this.calls.push({ timestamp, duration, success });
        this.pruneWindow(timestamp);
        if (this._state === 'closed' && this.calls.length >= this.config.minimumThroughput) {
            const snap = this.snapshot();
            if (snap.failureRate >= this.config.failureRateThreshold) {
                this.transitionTo('open');
            }
            else if (this.config.slowCallRateThreshold !== undefined &&
                snap.slowCallRate >= this.config.slowCallRateThreshold) {
                this.transitionTo('open');
            }
        }
    }
    pruneWindow(now) {
        if (this.config.window.type === 'count') {
            if (this.calls.length > this.config.window.size) {
                this.calls = this.calls.slice(this.calls.length - this.config.window.size);
            }
        }
        else {
            const windowMs = this.config.window.size;
            this.calls = this.calls.filter(c => now - c.timestamp <= windowMs);
        }
    }
}
/**
 * Enterprise-grade Breaker Registry (`IBreakerRegistry`).
 *
 * Maintains independent circuit breakers per protected dependency
 * (adapters, tiers, and origins).
 *
 * @public
 */
export class BreakerRegistry {
    breakers = new Map();
    get(name, config) {
        let breaker = this.breakers.get(name);
        if (!breaker) {
            breaker = new CircuitBreaker(name, config);
            this.breakers.set(name, breaker);
        }
        return breaker;
    }
    all() {
        const snapshots = [];
        for (const breaker of this.breakers.values()) {
            snapshots.push(breaker.snapshot());
        }
        return snapshots;
    }
}
/**
 * Enterprise-grade Full-Jitter Exponential Backoff Retry Policy (`IRetryPolicy`).
 *
 * @public
 */
export class ExponentialBackoffRetryPolicy {
    maxAttempts;
    baseDelayMs;
    maxDelayMs;
    budgetRatio;
    constructor(options = {}) {
        this.maxAttempts = options.maxAttempts ?? 3;
        this.baseDelayMs = options.baseDelayMs ?? 200;
        this.maxDelayMs = options.maxDelayMs ?? 10000;
        this.budgetRatio = options.budgetRatio ?? 0.1;
    }
    delayMs(attempt, error) {
        const exponential = this.baseDelayMs * Math.pow(2, attempt - 1);
        const capped = Math.min(this.maxDelayMs, exponential);
        // Full jitter: random value between 0 and capped delay
        return Math.random() * capped;
    }
    isRetryable(error) {
        if (error instanceof CacheError) {
            return error.retryable;
        }
        return true;
    }
}
/**
 * Enterprise-grade Concurrency Bulkhead with queuing and backpressure.
 *
 * @public
 */
export class Bulkhead {
    config;
    activeCount = 0;
    queue = [];
    constructor(config) {
        this.config = config;
    }
    async enter(ctx) {
        if (ctx.signal.aborted) {
            throw CacheError.from(ctx.signal.reason, "ABORTED");
        }
        if (this.activeCount < this.config.maxConcurrent) {
            this.activeCount++;
            return this.createExitToken();
        }
        if (this.queue.length >= this.config.maxQueue) {
            throw new CacheError('Bulkhead queue capacity exceeded. Request rejected.', "BULKHEAD_REJECTED", { retryable: true, countsAsFailure: false });
        }
        return new Promise((resolve, reject) => {
            let timer = undefined;
            const request = {
                resolve: () => {
                    if (timer)
                        clearTimeout(timer);
                    resolve(this.createExitToken());
                },
                reject: (err) => {
                    if (timer)
                        clearTimeout(timer);
                    reject(err);
                },
                signal: ctx.signal
            };
            if (this.config.queueTimeoutMs !== undefined && this.config.queueTimeoutMs > 0) {
                timer = setTimeout(() => {
                    this.removeQueueRequest(request);
                    reject(new CacheError('Bulkhead queue timeout exceeded', "BULKHEAD_REJECTED", {
                        retryable: true,
                        countsAsFailure: false
                    }));
                }, this.config.queueTimeoutMs);
                if (typeof timer.unref === 'function') {
                    timer.unref();
                }
            }
            ctx.signal.addEventListener('abort', () => {
                this.removeQueueRequest(request);
                reject(CacheError.from(ctx.signal.reason, "ABORTED"));
            }, { once: true });
            this.queue.push(request);
        });
    }
    createExitToken() {
        let exited = false;
        return () => {
            if (exited)
                return;
            exited = true;
            this.activeCount--;
            this.processQueue();
        };
    }
    processQueue() {
        while (this.activeCount < this.config.maxConcurrent && this.queue.length > 0) {
            const next = this.queue.shift();
            if (!next.signal.aborted) {
                this.activeCount++;
                next.resolve();
            }
            else {
                next.reject(CacheError.from(next.signal.reason, "ABORTED"));
            }
        }
    }
    removeQueueRequest(request) {
        const idx = this.queue.indexOf(request);
        if (idx !== -1) {
            this.queue.splice(idx, 1);
        }
    }
}
/**
 * Enterprise-grade Resilience Executor (`IResilienceExecutor`).
 *
 * Composes per-target protection in strict order: Bulkhead → Breaker → Retry → Timeout → fn.
 * Also supports tail-latency hedging for read operations.
 *
 * @public
 */
export class ResilienceExecutor {
    breakers;
    bulkheads = new Map();
    constructor(breakers) {
        this.breakers = breakers;
    }
    async execute(target, profile, fn, ctx) {
        // 1. Bulkhead
        let exitBulkhead = undefined;
        if (profile.bulkhead) {
            let bulkhead = this.bulkheads.get(target);
            if (!bulkhead) {
                bulkhead = new Bulkhead(profile.bulkhead);
                this.bulkheads.set(target, bulkhead);
            }
            exitBulkhead = await bulkhead.enter(ctx);
        }
        try {
            const breaker = profile.breaker !== undefined ? this.breakers.get(target, profile.breaker) : undefined;
            const retry = profile.retry ?? new ExponentialBackoffRetryPolicy();
            const runWithRetry = async (signal) => {
                let attempt = 1;
                while (true) {
                    if (signal.aborted) {
                        throw CacheError.from(signal.reason, "ABORTED");
                    }
                    try {
                        // Timeout wrapping
                        const taskPromise = this.executeWithTimeout(fn, profile.timeoutMs, signal);
                        // Hedging support for reads
                        if (profile.hedgeAfterMs !== undefined && profile.hedgeAfterMs > 0) {
                            return await this.executeWithHedging(taskPromise, fn, profile.hedgeAfterMs, signal);
                        }
                        if (breaker) {
                            return await breaker.execute(() => taskPromise, ctx);
                        }
                        return await taskPromise;
                    }
                    catch (err) {
                        if (attempt >= retry.maxAttempts || !retry.isRetryable(err) || signal.aborted) {
                            throw err;
                        }
                        const delay = retry.delayMs(attempt, err);
                        attempt++;
                        await new Promise(resolve => setTimeout(resolve, delay));
                    }
                }
            };
            return await runWithRetry(ctx.signal);
        }
        finally {
            if (exitBulkhead) {
                exitBulkhead();
            }
        }
    }
    async executeWithTimeout(fn, timeoutMs, parentSignal) {
        if (!timeoutMs || timeoutMs <= 0) {
            return fn(parentSignal);
        }
        const controller = new AbortController();
        const abortListener = () => controller.abort(parentSignal.reason);
        parentSignal.addEventListener('abort', abortListener, { once: true });
        const timer = setTimeout(() => {
            controller.abort(new CacheError(`Operation timed out after ${timeoutMs}ms`, "DEADLINE_EXCEEDED"));
        }, timeoutMs);
        if (typeof timer.unref === 'function') {
            timer.unref();
        }
        try {
            return await fn(controller.signal);
        }
        catch (err) {
            if (controller.signal.aborted && !parentSignal.aborted) {
                throw new CacheError(`Operation timed out after ${timeoutMs}ms`, "DEADLINE_EXCEEDED", {
                    cause: err,
                    retryable: true
                });
            }
            throw err;
        }
        finally {
            clearTimeout(timer);
            parentSignal.removeEventListener('abort', abortListener);
        }
    }
    async executeWithHedging(primaryPromise, fn, hedgeAfterMs, signal) {
        let hedgeTimer = undefined;
        let hedgePromise = undefined;
        const hedgeController = new AbortController();
        const hedgeTriggers = new Promise((resolve, reject) => {
            hedgeTimer = setTimeout(() => {
                if (signal.aborted)
                    return;
                hedgePromise = fn(hedgeController.signal);
                hedgePromise.then(resolve, reject);
            }, hedgeAfterMs);
            if (typeof hedgeTimer.unref === 'function') {
                hedgeTimer.unref();
            }
        });
        try {
            return await Promise.race([primaryPromise, hedgeTriggers]);
        }
        finally {
            if (hedgeTimer)
                clearTimeout(hedgeTimer);
            hedgeController.abort(new Error('Primary completed'));
        }
    }
}
