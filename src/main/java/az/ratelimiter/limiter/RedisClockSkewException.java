package az.ratelimiter.limiter;

import org.springframework.dao.DataAccessException;

/**
 * A limit check came back in time but Redis says it ran after its deadline, so the request was not counted and the
 * result cannot be used. Either the call was slow on this side (connection setup, a JVM pause) or Redis's clock is
 * ahead of this instance's by more than the deadline margin; {@link RedisRateLimiter} retries once to tell the two
 * apart, and the message shows the measured difference.
 *
 * <p>A {@link DataAccessException} on purpose: it is handled like any other Redis failure. The policy's fallback
 * answers the request, and if it keeps happening the circuit breaker opens and the transition shows up in the log.
 */
public class RedisClockSkewException extends DataAccessException {

    public RedisClockSkewException(long redisTimeMs, long appTimeMs) {
        super("Redis ran the limit check after its deadline; Redis clock is ~" + (redisTimeMs - appTimeMs)
                + " ms ahead of this instance");
    }
}
