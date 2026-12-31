import { IDistributedLockProvider, IKeyedMutex, ISingleFlight, ISynchronizationProvider } from "./../../../types";
export declare class SynchronizationProvider implements ISynchronizationProvider {
    readonly singleFlight: ISingleFlight;
    readonly mutex: IKeyedMutex;
    readonly distributedLock?: IDistributedLockProvider;
}
//# sourceMappingURL=SynchronizationProvider.d.ts.map