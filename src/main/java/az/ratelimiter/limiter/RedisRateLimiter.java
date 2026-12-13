package az.ratelimiter.limiter;

import az.ratelimiter.config.RateLimitProperties;
import az.ratelimiter.config.RateLimitProperties.Policy;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.LongFunction;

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
     * Checks and counts one request.
     *
     * @param identity whose quota to use, e.g. {@code user:123} or {@code ip:10.0.0.7}
     * @throws RedisClockSkewException if Redis ran the check after its deadline although the answer came in time
     */
    public RateLimitDecision tryAcquire(String identity, Policy policy) {
        return withDeadline(deadline -> tryAcquire(identity, policy, deadline));
    }

    /**
     * Takes up to {@code policy.leaseSize()} tokens at once for this instance to spend locally.
     *
     * @throws RedisClockSkewException if Redis ran the call after its deadline although the answer came in time
     */
    public LeaseGrant acquireLease(String identity, Policy policy) {
        return withDeadline(deadline -> acquireLease(identity, policy, deadline));
    }

    RateLimitDecision tryAcquire(String identity, Policy policy, long deadline) {
        // Sharded: this request is checked against one random shard and that shard's share of the limit only.
        String key = key(identity, policy, randomShard(policy));
        long limit = policy.shardLimit();

        return switch (policy.algorithm()) {
            case FIXED_WINDOW -> {
                List<Long> result = fixedWindow(key, policy, limit, 1, deadline);
                boolean allowed = result.get(0) == 1;
                yield new RateLimitDecision(allowed, limit, result.get(1), allowed ? 0 : result.get(2));
            }
            case SLIDING_WINDOW_LOG -> {
                List<Long> result = checkDeadline(redis.execute(SLIDING_WINDOW_LOG, List.of(key),
                        Long.toString(policy.window().toMillis()), Long.toString(limit),
                        UUID.randomUUID().toString(), Long.toString(deadline)));
                boolean allowed = result.get(0) == 1;
                yield new RateLimitDecision(allowed, limit, result.get(1), allowed ? 0 : result.get(2));
            }
        };
    }

    LeaseGrant acquireLease(String identity, Policy policy, long deadline) {
        long wanted = policy.leaseSize();
        List<Long> result = fixedWindow(key(identity, policy), policy, policy.limit(), wanted, deadline);
        return new LeaseGrant(wanted, result.get(0), result.get(1), result.get(2));
    }

    private List<Long> fixedWindow(String key, Policy policy, long limit, long tokens, long deadline) {
        return checkDeadline(redis.execute(FIXED_WINDOW, List.of(key), Long.toString(policy.window().toMillis()),
                Long.toString(limit), Long.toString(deadline), Long.toString(tokens)));
    }

    private static List<Long> checkDeadline(List<Long> result) {
        if (result.get(0) == -1) {
            throw new RedisClockSkewException(result.get(1), System.currentTimeMillis());
        }
        return result;
    }

    private <T> T withDeadline(LongFunction<T> call) {
        try {
            return call.apply(System.currentTimeMillis() + deadlineMs);
        } catch (RedisClockSkewException e) {
            // We are still waiting, so the request must be decided. Usually the call itself was slow on our side:
            // the first one opens the connection and loads the script, or the JVM paused. One retry with a fresh
            // deadline settles it; only a clock that is really ahead makes the retry miss its deadline too.
            return call.apply(System.currentTimeMillis() + deadlineMs);
        }
    }

    private static int randomShard(Policy policy) {
        return policy.shards() == 1 ? 0 : ThreadLocalRandom.current().nextInt(policy.shards());
    }

    /**
     * {@code rate_limit:user:123:search:fixed_window}. Identity and endpoint, never the plan or the limit: a key with
     * the plan in it would hand out a fresh quota every time the plan changes.
     */
    static String key(String identity, Policy policy) {
        return "rate_limit:" + identity + ":" + policy.name() + ":" + policy.algorithm().keySuffix();
    }

    /**
     * Sharded: {@code rate_limit:api_key:ab12:partner-export:fixed_window:shard:3}. No {@code {hash tag}} on purpose:
     * the shards must hash to different Redis Cluster slots, i.e. different nodes, or sharding spreads nothing.
     */
    static String key(String identity, Policy policy, int shard) {
        return policy.shards() == 1 ? key(identity, policy) : key(identity, policy) + ":shard:" + shard;
    }
}
