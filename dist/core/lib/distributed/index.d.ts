import type { CacheKey, ConsistencyModel, DistributedConfig, EntryHeader, IBackgroundScheduler, ICacheAdapter, IClock, IDistributedEvictionCoordinator, IKeyStrategy, InvalidationTarget, IOperationContextFactory, OperationContext, ReconcileReport } from './../../../types';
import type { EpochTracker } from './../epochs';
import type { Instrumentation } from './../telemetry';
export interface CoordinatorDeps {
    readonly config: DistributedConfig;
    readonly nodeId: string;
    readonly epochs?: EpochTracker;
    readonly keys: IKeyStrategy;
    readonly clock: IClock;
    readonly scheduler: IBackgroundScheduler;
    readonly contexts: IOperationContextFactory;
    readonly obs: Instrumentation;
    /** Adapters private to this node (isolate/host scope). Shared (cluster) adapters must NOT be listed. */
    readonly localAdapters: () => readonly ICacheAdapter[];
}
/**
 * Layers of defence against stale L1s (see design §11):
 * 1. **Broadcast** — peers drop local copies on a bus message (fast, lossy).
 * 2. **Epochs** — entries carry epochs; a lost message is still caught on the next read.
 * 3. **Reconciliation** — periodic epoch refresh heals missed messages (anti-entropy).
 * 4. **TTL cap** — enforced by tier config (`TierSpec.ttl`), bounding worst-case staleness.
 *
 * Remote messages only ever touch LOCAL adapters: a peer's write already updated the shared tier,
 * so evicting from it would destroy the fresh value.
 */
export declare class DistributedEvictionCoordinator implements IDistributedEvictionCoordinator {
    private readonly d;
    readonly consistency: ConsistencyModel;
    /** True between a successful `start()` and `stop()`. */
    busConnected: boolean;
    lastReconcileAt?: number;
    private unsubscribe?;
    private timer?;
    constructor(d: CoordinatorDeps);
    start(ctx: OperationContext): Promise<void>;
    stop(ctx: OperationContext): Promise<void>;
    announce(target: InvalidationTarget, ctx: OperationContext): Promise<void>;
    isEntryCurrent(_key: CacheKey, header: EntryHeader): boolean;
    reconcile(ctx: OperationContext): Promise<ReconcileReport>;
    private onMessage;
    private apply;
    private purgeLocalByPrefix;
    private purgeLocalByTag;
    private scopeOf;
}
//# sourceMappingURL=index.d.ts.map