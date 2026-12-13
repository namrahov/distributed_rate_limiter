package az.ratelimiter.limiter;

import az.ratelimiter.config.RateLimitProperties.Policy;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Service;

import java.time.Duration;

/**
 * The limit check the gateway calls: the shared Redis state when Redis answers, the policy's
 * {@link RedisFailurePolicy} when it does not.
 */
@Service
public class RateLimitService {

    private static final Logger log = LoggerFactory.getLogger(RateLimitService.class);

    private final RedisRateLimiter redisLimiter;
    private final TokenLeases leases;
    private final GlobalQuotas globalQuotas;
    private final LocalRateLimiter localLimiter;
    private final CircuitBreaker breaker;
    private final Duration openStateDuration;

    public RateLimitService(RedisRateLimiter redisLimiter, TokenLeases leases, GlobalQuotas globalQuotas,
                            LocalRateLimiter localLimiter, CircuitBreaker breaker) {
        this.redisLimiter = redisLimiter;
        this.leases = leases;
        this.globalQuotas = globalQuotas;
        this.localLimiter = localLimiter;
        this.breaker = breaker;
        // A FAIL_CLOSED caller is told to come back when the breaker next lets a call through to Redis.
        this.openStateDuration = Duration.ofMillis(
                breaker.getCircuitBreakerConfig().getWaitIntervalFunctionInOpenState().apply(1));
    }

    /**
     * @throws RateLimiterUnavailableException if Redis cannot answer and the policy is FAIL_CLOSED
     */
    public RateLimitDecision tryAcquire(String identity, Policy policy) {
        try {
            if (policy.globalQuota() != null) {
                // Regional calls inside go through the breaker one by one: the cross-region call must not count as
                // a slow regional one.
                return globalQuotas.tryAcquire(identity, policy);
            }
            if (policy.leaseSize() != null) {
                // While Redis is down, tokens already leased are still spent; the fallback starts when they run out.
                return leases.tryAcquire(identity, policy,
                        () -> breaker.executeSupplier(() -> redisLimiter.acquireLease(identity, policy)));
            }
            return breaker.executeSupplier(() -> redisLimiter.tryAcquire(identity, policy));
        } catch (CallNotPermittedException | DataAccessException e) {
            return fallback(identity, policy, e);
        }
    }

    private RateLimitDecision fallback(String identity, Policy policy, RuntimeException cause) {
        log.debug("Redis unavailable for policy {} ({}): {}", policy.name(), policy.onRedisFailure(),
                cause.getMessage());
        return switch (policy.onRedisFailure()) {
            case FAIL_CLOSED -> throw new RateLimiterUnavailableException(
                    "Rate limiter unavailable for policy " + policy.name(), openStateDuration.toMillis(), cause);
            case LOCAL_LIMIT -> localLimiter.tryAcquire(identity, policy);
        };
    }
}
