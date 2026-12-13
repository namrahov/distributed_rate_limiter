package az.ratelimiter.limiter;

/**
 * The outcome of one limit check.
 *
 * @param count        requests counted in the current window, including this one when it was allowed
 * @param retryAfterMs when rejected: how long until a request would be allowed again; 0 when allowed
 */
public record RateLimitDecision(boolean allowed, long limit, long count, long retryAfterMs) {

    public long remaining() {
        return Math.max(0, limit - count);
    }

    /** Retry-After is in whole seconds; round up so a client that obeys it is never rejected again. */
    public long retryAfterSeconds() {
        return Math.max(1, Math.ceilDiv(retryAfterMs, 1000));
    }
}
