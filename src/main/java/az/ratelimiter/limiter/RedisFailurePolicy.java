package az.ratelimiter.limiter;

/**
 * What a policy does when Redis cannot answer (down, timing out, out of memory, or the circuit breaker is open).
 * There is no single right answer: it is a choice between protection and availability, made per endpoint.
 */
public enum RedisFailurePolicy {

    /**
     * Reject every request with 503 until Redis is back. For endpoints where letting an attacker through is worse
     * than being down: login, OTP. Not 429, because the caller did not exceed anything; the limiter is missing.
     */
    FAIL_CLOSED,

    /**
     * Each instance limits on its own, with {@code local-limit} per caller and window kept in its memory. It does not
     * add up to the global limit: N instances let through up to N x local-limit, and less when traffic is uneven.
     * <ul>
     *   <li>local-limit well below the global limit: a strict fallback (payment).</li>
     *   <li>local-limit equal to the global limit: in effect fail-open, but one caller still cannot flood one
     *       instance (catalog, search).</li>
     * </ul>
     */
    LOCAL_LIMIT
}
