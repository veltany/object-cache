/**
 * Abstract Redis client interface required by {@link RedisAdapter} to remain
 * agnostic to specific client libraries (e.g., `redis` npm package or `ioredis`).
 *
 * @public
 */
export interface IRedisClient {
    connect(): Promise<void>;
    quit(): Promise<void>;
    ping(): Promise<string>;
    hGet(key: string, field: string): Promise<string | undefined>;
    hGetAll(key: string): Promise<Record<string, string> | undefined>;
    hSet(key: string, values: Record<string, string | Buffer>): Promise<number>;
    del(key: string | string[]): Promise<number>;
    exists(key: string): Promise<number>;
    pExpire(key: string, ttlMs: number): Promise<boolean>;
    eval(script: string, options: {
        keys: string[];
        arguments: string[];
    }): Promise<any>;
    scan(cursor: number, options?: {
        match?: string;
        count?: number;
    }): Promise<{
        cursor: number;
        keys: string[];
    }>;
    publish(channel: string, message: string | Buffer): Promise<number>;
    duplicate(): IRedisClient;
    subscribe(channel: string, callback: (message: string | Buffer) => void): Promise<void>;
    unsubscribe(channel: string): Promise<void>;
}
//# sourceMappingURL=types.d.ts.map