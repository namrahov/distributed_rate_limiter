package az.ratelimiter.config;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DataAccessException;

import java.time.Duration;

/**
 * Circuit breaker around the rate-limit calls to Redis.
 *
 * <ul>
 *   <li>CLOSED: calls go to Redis; failures and slow calls are counted over the last 20 calls.</li>
 *   <li>OPEN (at least half of them failed or took over 50 ms): for 5 s no call reaches Redis at all and every
 *       request goes straight to its policy's fallback. Without this, a dead Redis would cost each request a full
 *       timeout (100 ms) against a 5 ms budget, and a merely slow Redis would slow down every endpoint.</li>
 *   <li>HALF_OPEN: 3 trial calls decide whether Redis is back (CLOSED) or not (OPEN again).</li>
 * </ul>
 */
@Configuration
public class RedisCircuitBreakerConfig {

    public static final Duration OPEN_STATE_DURATION = Duration.ofSeconds(5);

    private static final Logger log = LoggerFactory.getLogger(RedisCircuitBreakerConfig.class);

    @Bean
    public CircuitBreaker rateLimitRedisCircuitBreaker() {
        CircuitBreaker breaker = CircuitBreaker.of("rate-limit-redis", CircuitBreakerConfig.custom()
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                .slidingWindowSize(20)
                .minimumNumberOfCalls(10)
                .failureRateThreshold(50)
                .slowCallDurationThreshold(Duration.ofMillis(50))
                .slowCallRateThreshold(50)
                .waitDurationInOpenState(OPEN_STATE_DURATION)
                .permittedNumberOfCallsInHalfOpenState(3)
                // Spring wraps every Redis client error in one: connection refused, timeout, OOM under noeviction.
                .recordExceptions(DataAccessException.class)
                .build());
        breaker.getEventPublisher().onStateTransition(event ->
                log.warn("Rate-limit Redis circuit breaker: {}", event.getStateTransition()));
        return breaker;
    }
}
