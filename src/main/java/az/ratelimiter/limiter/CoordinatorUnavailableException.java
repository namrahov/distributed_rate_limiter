package az.ratelimiter.limiter;

/**
 * The global quota coordinator could not answer (down, too slow, its circuit breaker open). Deliberately not a
 * {@code DataAccessException}: the region's own Redis is fine, so the regional circuit breaker and the endpoint's
 * on-redis-failure policy must not react to it. The region falls back to its static share instead.
 */
public class CoordinatorUnavailableException extends RuntimeException {

    public CoordinatorUnavailableException(String message, Throwable cause) {
        super(message, cause);
    }
}
