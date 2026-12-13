package az.ratelimiter.limiter;

import az.ratelimiter.config.RateLimitProperties.GlobalQuota;
import az.ratelimiter.config.RateLimitProperties.Policy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Exercises the Redis path once at startup, before the web server opens its port.
 *
 * <p>Found in the two-instance load test: a fresh instance hit by a burst opened its circuit breaker within a
 * second. The first calls were slow, not failing: Lettuce connects lazily, Redis does not know the scripts yet
 * (EVALSHA, NOSCRIPT, EVAL), and the JIT has not compiled the path. Over half of the first 20 calls took more than
 * the 50 ms slow-call threshold, the breaker opened, and the requests went to the local fallback: each instance
 * allowed its own local limit, together twice the global one (and a FAIL_CLOSED endpoint would have answered 503).
 *
 * <p>A failure here is only logged: the app must start while Redis is down, its fallbacks are made for exactly that.
 */
@Component
public class RedisWarmup implements SmartInitializingSingleton {

    private static final Logger log = LoggerFactory.getLogger(RedisWarmup.class);
    private static final int ROUNDS = 200;

    private final RedisRateLimiter redisLimiter;
    private final StringRedisTemplate redis;
    private final GlobalQuotas globalQuotas;
    private final GlobalCoordinator coordinator;

    public RedisWarmup(RedisRateLimiter redisLimiter, StringRedisTemplate redis, GlobalQuotas globalQuotas,
                       GlobalCoordinator coordinator) {
        this.redisLimiter = redisLimiter;
        this.redis = redis;
        this.globalQuotas = globalQuotas;
        this.coordinator = coordinator;
    }

    @Override
    public void afterSingletonsInstantiated() {
        String identity = "warmup:" + UUID.randomUUID();
        Policy fixed = policy(Algorithm.FIXED_WINDOW);
        Policy sliding = policy(Algorithm.SLIDING_WINDOW_LOG);
        Policy counter = policy(Algorithm.SLIDING_WINDOW_COUNTER);
        Policy bucket = policy(Algorithm.TOKEN_BUCKET);
        long start = System.nanoTime();
        try {
            for (int i = 0; i < ROUNDS; i++) {
                redisLimiter.tryAcquire(identity, fixed);
                redisLimiter.tryAcquire(identity, sliding);
                redisLimiter.tryAcquire(identity, counter);
                redisLimiter.tryAcquire(identity, bucket);
                redisLimiter.acquireLease(identity, fixed);
            }
            globalQuotas.warmUp(identity, new Policy("warmup", "/", Algorithm.FIXED_WINDOW, 1_000_000,
                    Duration.ofSeconds(1), null, null, null, null,
                    new GlobalQuota(GlobalQuotaMode.DYNAMIC, Map.of("warmup", 100), 1)));
            log.info("Redis rate-limit path warmed up in {} ms",
                    Duration.ofNanos(System.nanoTime() - start).toMillis());
        } catch (DataAccessException e) {
            log.warn("Redis warm-up failed, starting anyway (fallbacks apply until Redis answers): {}",
                    e.getMessage());
        } finally {
            try {
                redis.delete(List.of(RedisRateLimiter.key(identity, fixed),
                        RedisRateLimiter.key(identity, sliding), RedisRateLimiter.key(identity, counter),
                        RedisRateLimiter.key(identity, bucket)));
            } catch (DataAccessException ignored) {
                // The keys expire within a second anyway.
            }
        }

        // Separately: an unreachable coordinator must not keep the regional path cold, nor the other way round.
        try {
            coordinator.warmUp();
        } catch (DataAccessException e) {
            log.warn("Global coordinator warm-up failed, starting anyway (regions use their static share until it "
                    + "answers): {}", e.getMessage());
        }
    }

    private static Policy policy(Algorithm algorithm) {
        return new Policy("warmup", "/", algorithm, 1_000_000, Duration.ofSeconds(1), null, null,
                algorithm == Algorithm.FIXED_WINDOW ? 1 : null, null);
    }
}
