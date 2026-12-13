package az.ratelimiter.limiter;

import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

import java.time.Duration;
import java.util.List;
import java.util.function.LongFunction;

/** The Lua scripts and the deadline handling shared by every Redis the limiter talks to. */
final class Scripts {

    static final RedisScript<List<Long>> FIXED_WINDOW = load("fixed_window.lua");
    static final RedisScript<List<Long>> SLIDING_WINDOW_LOG = load("sliding_window_log.lua");
    static final RedisScript<List<Long>> SLIDING_WINDOW_COUNTER = load("sliding_window_counter.lua");
    static final RedisScript<List<Long>> TOKEN_BUCKET = load("token_bucket.lua");
    static final RedisScript<List<Long>> REGIONAL_TAKE = load("regional_take.lua");
    static final RedisScript<List<Long>> REGIONAL_REFILL = load("regional_refill.lua");

    private Scripts() {
    }

    /** fixed_window.lua: {tokens granted, count, ms until the window ends}. */
    static List<Long> fixedWindow(StringRedisTemplate redis, String key, Duration window, long limit, long tokens,
                                  long deadline) {
        return checkDeadline(redis.execute(FIXED_WINDOW, List.of(key), Long.toString(window.toMillis()),
                Long.toString(limit), Long.toString(deadline), Long.toString(tokens)));
    }

    /** Every script answers {-1, Redis time} when it started after its deadline and therefore changed nothing. */
    static List<Long> checkDeadline(List<Long> result) {
        if (result.get(0) == -1) {
            throw new RedisClockSkewException(result.get(1), System.currentTimeMillis());
        }
        return result;
    }

    /**
     * Runs {@code call} with a deadline {@code deadlineMs} from now. We are still waiting when a late result comes
     * back, so the request must be decided: usually the call itself was slow on our side (the first one opens the
     * connection and loads the script, or the JVM paused). One retry with a fresh deadline settles it; only a clock
     * that is really ahead makes the retry miss its deadline too.
     */
    static <T> T withDeadline(long deadlineMs, LongFunction<T> call) {
        try {
            return call.apply(System.currentTimeMillis() + deadlineMs);
        } catch (RedisClockSkewException e) {
            return call.apply(System.currentTimeMillis() + deadlineMs);
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static RedisScript<List<Long>> load(String name) {
        return (RedisScript) RedisScript.of(new ClassPathResource("scripts/" + name), List.class);
    }
}
