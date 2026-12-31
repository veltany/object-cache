import { IRandom } from "../../../types";
/**
 * Standard pseudo-random number generator implementation.
 *
 * Wraps Math.random (or cryptographically secure random sources) to provide values in `[0, 1)`
 * for TTL jitter, backoff calculations, and probabilistic early refresh strategies.
 *
 * @public
 */
export declare class SystemRandom implements IRandom {
    /**
     * Generates a pseudo-random floating-point number in the range `[0, 1)`.
     */
    next(): number;
}
//# sourceMappingURL=random.d.ts.map