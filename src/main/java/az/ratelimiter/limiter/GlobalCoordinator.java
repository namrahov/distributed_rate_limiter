package az.ratelimiter.limiter;

import az.ratelimiter.config.RateLimitProperties;
import az.ratelimiter.config.RateLimitProperties.Policy;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.lettuce.core.ClientOptions;
import io.lettuce.core.SocketOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceClientConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.function.Supplier;

/**
 * The global quota coordinator: one Redis that holds each caller's global counter and that every region reaches
 * over a cross-region link. It runs the same fixed-window script as a regional Redis; only the caller differs.
 *
 * <p>It has its own connection, timeout and circuit breaker. The connection factory is created here, not as a bean:
 * a second {@code RedisConnectionFactory} bean would turn off Spring Boot's auto-configuration of the regional one.
 * And a slow or dead coordinator must not open the regional breaker: that would send every endpoint of the region
 * to its local fallback although the regional Redis is fine.
 */
@Component
public class GlobalCoordinator implements DisposableBean {

    private static final Logger log = LoggerFactory.getLogger(GlobalCoordinator.class);

    private final LettuceConnectionFactory connectionFactory;
    private final StringRedisTemplate redis;
    private final CircuitBreaker breaker;
    private final long deadlineMs;

    public GlobalCoordinator(RateLimitProperties properties) {
        RateLimitProperties.Coordinator coordinator = properties.coordinator();
        LettuceClientConfiguration client = LettuceClientConfiguration.builder()
                .commandTimeout(coordinator.timeout())
                .clientOptions(ClientOptions.builder()
                        .socketOptions(SocketOptions.builder().connectTimeout(coordinator.timeout()).build())
                        .build())
                .build();
        this.connectionFactory = new LettuceConnectionFactory(
                new RedisStandaloneConfiguration(coordinator.host(), coordinator.port()), client);
        this.connectionFactory.afterPropertiesSet();
        this.connectionFactory.start();
        this.redis = new StringRedisTemplate(connectionFactory);
        this.deadlineMs = coordinator.deadline().toMillis();

        // Like the regional breaker, but "slow" means slow for a cross-region call: most of the timeout.
        this.breaker = CircuitBreaker.of("global-coordinator", CircuitBreakerConfig.custom()
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                .slidingWindowSize(20)
                .minimumNumberOfCalls(10)
                .failureRateThreshold(50)
                .slowCallDurationThreshold(coordinator.timeout().multipliedBy(4).dividedBy(5))
                .slowCallRateThreshold(50)
                .waitDurationInOpenState(Duration.ofSeconds(5))
                .permittedNumberOfCallsInHalfOpenState(3)
                .recordExceptions(DataAccessException.class)
                .build());
        breaker.getEventPublisher().onStateTransition(event ->
                log.warn("Global coordinator circuit breaker: {}", event.getStateTransition()));
    }

    /**
     * Counts one request in the global counter (GLOBAL mode).
     *
     * @throws CoordinatorUnavailableException if the coordinator cannot answer
     */
    public RateLimitDecision tryAcquire(String identity, Policy policy) {
        List<Long> result = call(() -> Scripts.withDeadline(deadlineMs, deadline ->
                Scripts.fixedWindow(redis, key(identity, policy), policy.window(), policy.limit(), 1, deadline)));
        boolean allowed = result.get(0) == 1;
        return new RateLimitDecision(allowed, policy.limit(), result.get(1), allowed ? 0 : result.get(2),
                DecisionSource.GLOBAL_COORDINATOR);
    }

    /**
     * Takes up to {@code batchSize} tokens of the caller's global quota for a region (DYNAMIC mode).
     *
     * @throws CoordinatorUnavailableException if the coordinator cannot answer
     */
    public LeaseGrant grant(String identity, Policy policy) {
        long wanted = policy.globalQuota().batchSize();
        List<Long> result = call(() -> Scripts.withDeadline(deadlineMs, deadline ->
                Scripts.fixedWindow(redis, key(identity, policy), policy.window(), policy.limit(), wanted, deadline)));
        return new LeaseGrant(wanted, result.get(0), result.get(1), result.get(2));
    }

    /** Opens the connection and loads the script before the first request needs them. */
    void warmUp() {
        String key = "rate_limit:warmup:global";
        for (int i = 0; i < 3; i++) {
            Scripts.withDeadline(deadlineMs, deadline ->
                    Scripts.fixedWindow(redis, key, Duration.ofSeconds(1), 1_000_000, 1, deadline));
        }
        redis.delete(key);
    }

    /** For metrics and inspection. */
    public CircuitBreaker breaker() {
        return breaker;
    }

    static String key(String identity, Policy policy) {
        return "rate_limit:" + identity + ":" + policy.name() + ":global";
    }

    private <T> T call(Supplier<T> coordinatorCall) {
        try {
            return breaker.executeSupplier(coordinatorCall);
        } catch (CallNotPermittedException | DataAccessException e) {
            throw new CoordinatorUnavailableException("Global coordinator unavailable: " + e.getMessage(), e);
        }
    }

    @Override
    public void destroy() {
        connectionFactory.destroy();
    }
}
