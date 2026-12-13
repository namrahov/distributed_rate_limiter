package az.ratelimiter.limiter;

/** Redis cannot answer and the policy is {@link RedisFailurePolicy#FAIL_CLOSED}: the request must be refused. */
public class RateLimiterUnavailableException extends RuntimeException {

    private final long retryAfterMs;

    public RateLimiterUnavailableException(String message, long retryAfterMs, Throwable cause) {
        super(message, cause);
        this.retryAfterMs = retryAfterMs;
    }

    public long retryAfterSeconds() {
        return Math.max(1, Math.ceilDiv(retryAfterMs, 1000));
    }
}
