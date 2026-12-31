import { IDistributedLockProvider, IKeyedMutex, ISingleFlight, ISynchronizationProvider } from "./../../../types";
import { InMemoryDistributedLockProvider } from "./distributionLock";
import { SingleFlight } from "./fencedLease";
import { KeyedMutex } from "./keyedmutex";


export class SynchronizationProvider implements ISynchronizationProvider {

  public  readonly singleFlight: ISingleFlight = new SingleFlight()
  public readonly mutex: IKeyedMutex = new KeyedMutex()
  public readonly distributedLock?: IDistributedLockProvider = new InMemoryDistributedLockProvider()

}
