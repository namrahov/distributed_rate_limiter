package az.ratelimiter.limiter;

import az.ratelimiter.config.RateLimitProperties;
import az.ratelimiter.config.RateLimitProperties.Policy;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.UUID;

/**
 * Checks and counts a request against the shared state in Redis, with one atomic Lua script per algorithm.
 *
 * <p>The shared state is what makes the limit global: 50 instances each keeping a local counter would let a user
 * through 50 times the limit. And the check must be atomic in Redis: {@code synchronized} or a Java lock only
 * serializes threads of one JVM, while two instances can still both read 99 and both allow the 100th request.
 */
@Component
public class RedisRateLimiter {

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static final RedisScript<List<Long>> FIXED_WINDOW =
            (RedisScript) RedisScript.of(new ClassPathResource("scripts/fixed_window.lua"), List.class);

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static final RedisScript<List<Long>> SLIDING_WINDOW_LOG =
            (RedisScript) RedisScript.of(new ClassPathResource("scripts/sliding_window_log.lua"), List.class);

    private final StringRedisTemplate redis;
    private final long deadlineMs;

    public RedisRateLimiter(StringRedisTemplate redis, RateLimitProperties properties) {
        this.redis = redis;
        this.deadlineMs = properties.redisDeadline().toMillis();
    }

    /**
     * @param identity whose quota to use, e.g. {@code user:123} or {@code ip:10.0.0.7}
     * @throws RedisClockSkewException if Redis ran the check after its deadline although the answer came in time
     */
    public RateLimitDecision tryAcquire(String identity, Policy policy) {
        try {
            return tryAcquire(identity, policy, System.currentTimeMillis() + deadlineMs);
        } catch (RedisClockSkewException e) {
            // We are still waiting, so the request must be decided. Usually the call itself was slow on our side:
            // the first one opens the connection and loads the script, or the JVM paused. One retry with a fresh
            // deadline settles it; only a clock that is really ahead makes the retry miss its deadline too.
            return tryAcquire(identity, policy, System.currentTimeMillis() + deadlineMs);
        }
    }

    RateLimitDecision tryAcquire(String identity, Policy policy, long deadline) {
        String key = key(identity, policy);
        String window = Long.toString(policy.window().toMillis());
        String limit = Long.toString(policy.limit());
        String deadlineArg = Long.toString(deadline);

        List<Long> result = switch (policy.algorithm()) {
            case FIXED_WINDOW -> redis.execute(FIXED_WINDOW, List.of(key), window, limit, deadlineArg);
            case SLIDING_WINDOW_LOG -> redis.execute(SLIDING_WINDOW_LOG, List.of(key), window, limit,
                    UUID.randomUUID().toString(), deadlineArg);
        };

        if (result.get(0) == -1) {
            throw new RedisClockSkewException(result.get(1), System.currentTimeMillis());
        }
        boolean allowed = result.get(0) == 1;
        long count = result.get(1);
        long retryAfterMs = allowed ? 0 : result.get(2);
        return new RateLimitDecision(allowed, policy.limit(), count, retryAfterMs);
    }

    /**
     * {@code rate_limit:user:123:search:fixed_window}. Identity and endpoint, never the plan or the limit: a key with
     * the plan in it would hand out a fresh quota every time the plan changes.
     */
    static String key(String identity, Policy policy) {
        return "rate_limit:" + identity + ":" + policy.name() + ":" + policy.algorithm().keySuffix();
    }
}
