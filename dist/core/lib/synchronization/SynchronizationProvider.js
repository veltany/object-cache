import { InMemoryDistributedLockProvider } from "./distributionLock";
import { SingleFlight } from "./fencedLease";
import { KeyedMutex } from "./keyedmutex";
export class SynchronizationProvider {
    singleFlight = new SingleFlight();
    mutex = new KeyedMutex();
    distributedLock = new InMemoryDistributedLockProvider();
}
