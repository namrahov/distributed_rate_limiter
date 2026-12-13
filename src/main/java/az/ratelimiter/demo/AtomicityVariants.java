package az.ratelimiter.demo;

import az.ratelimiter.config.RateLimitProperties.Policy;
import az.ratelimiter.limiter.Algorithm;
import az.ratelimiter.limiter.KeyBy;
import az.ratelimiter.limiter.RedisRateLimiter;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.RedisOperations;
import org.springframework.data.redis.core.SessionCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Four ways to do "if count < limit then count++" against Redis, for comparison (Q7). Only the last is what the real
 * limiter uses. Fixed window, 100 requests per minute, one counter per demo run.
 *
 * <ol>
 *   <li>{@link #naive}: read, decide in Java, write. Between the read and the write other requests read the same
 *       count: with count = 99, two of them both see room and both increment. Wrong under any concurrency.</li>
 *   <li>{@link #synchronizedNaive}: the same, inside {@code synchronized}. Correct within one JVM, and only there:
 *       a second gateway has its own lock and reads 99 just the same.</li>
 *   <li>{@link #watch}: optimistic locking. WATCH the key, read, MULTI/INCR/EXEC. EXEC fails if anyone changed the key
 *       since WATCH, and the attempt is repeated. Correct across gateways, but under contention most attempts fail and
 *       retry: more round trips exactly when the key is hot.</li>
 *   <li>{@link #lua}: the check and the write in one script, run by Redis as one step. Correct across gateways, one
 *       round trip, no retries.</li>
 * </ol>
 */
@Component
public class AtomicityVariants {

    static final long LIMIT = 100;
    static final Duration WINDOW = Duration.ofMinutes(1);
    private static final int MAX_WATCH_ATTEMPTS = 1000;

    private static final Policy LUA_POLICY = new Policy("atomicity-lua", "/demo", Algorithm.FIXED_WINDOW, LIMIT,
            WINDOW, null, null, null, null, null, null, KeyBy.GLOBAL);

    private final StringRedisTemplate redis;
    private final RedisRateLimiter luaLimiter;
    private final AtomicLong watchRetries = new AtomicLong();

    /** Test hook: runs after the count was read and before it is written, where the race happens. */
    volatile Runnable betweenReadAndWrite = () -> { };

    public AtomicityVariants(StringRedisTemplate redis, RedisRateLimiter luaLimiter) {
        this.redis = redis;
        this.luaLimiter = luaLimiter;
    }

    public boolean naive(String run) {
        return readDecideWrite(key("naive", run));
    }

    /** {@code synchronized} on this object: one lock per JVM, none between gateways. */
    public synchronized boolean synchronizedNaive(String run) {
        return readDecideWrite(key("synchronized", run));
    }

    private boolean readDecideWrite(String key) {
        if (count(redis.opsForValue().get(key)) >= LIMIT) {
            return false;
        }
        betweenReadAndWrite.run();
        Long count = redis.opsForValue().increment(key);
        if (count != null && count == 1) {
            // A separate call, the INCR + EXPIRE gap of Q1: if the app dies here, the key never expires.
            redis.expire(key, WINDOW);
        }
        return true;
    }

    public boolean watch(String run) {
        String key = key("watch", run);
        for (int attempt = 0; attempt < MAX_WATCH_ATTEMPTS; attempt++) {
            Boolean outcome = redis.execute(new SessionCallback<Boolean>() {
                @Override
                @SuppressWarnings("unchecked")
                public <K, V> Boolean execute(RedisOperations<K, V> operations) throws DataAccessException {
                    RedisOperations<String, String> ops = (RedisOperations<String, String>) operations;
                    ops.watch(key);
                    if (count(ops.opsForValue().get(key)) >= LIMIT) {
                        ops.unwatch();
                        return false;
                    }
                    betweenReadAndWrite.run();
                    ops.multi();
                    ops.opsForValue().increment(key);
                    ops.expire(key, WINDOW);
                    List<Object> results = ops.exec();
                    // Empty (or null): someone changed the key after WATCH, nothing was executed.
                    return results == null || results.isEmpty() ? null : true;
                }
            });
            if (outcome != null) {
                return outcome;
            }
            watchRetries.incrementAndGet();
        }
        return false;
    }

    public boolean lua(String run) {
        return luaLimiter.tryAcquire("demo:" + run, LUA_POLICY).allowed();
    }

    public long watchRetries() {
        return watchRetries.get();
    }

    static String key(String variant, String run) {
        return "rate_limit:demo:" + variant + ":" + run;
    }

    private static long count(String value) {
        return value == null ? 0 : Long.parseLong(value);
    }
}
