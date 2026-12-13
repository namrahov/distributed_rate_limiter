package az.ratelimiter.limiter;

import az.ratelimiter.config.RateLimitProperties.Policy;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * In-memory fallback used while Redis cannot answer: a fixed-window counter per caller, in this instance only.
 *
 * <p>Fixed window whatever the policy's algorithm: it is O(1) per caller and needs no request log. Its 2x burst at
 * a window boundary is acceptable for a fallback that is already approximate (it knows nothing of the other
 * instances).
 *
 * <p>Counters live in a size-bounded cache, so a flood of distinct callers (e.g. spoofed IPs) during an outage
 * cannot exhaust the heap. The price: when it is full, the least recently used callers are evicted and start again
 * from zero.
 */
@Component
public class LocalRateLimiter {

    private static final long MAX_CALLERS_PER_POLICY = 100_000;

    private final Map<String, Cache<String, AtomicLong>> counters = new ConcurrentHashMap<>();
    private final Clock clock;

    public LocalRateLimiter() {
        this(Clock.systemUTC());
    }

    LocalRateLimiter(Clock clock) {
        this.clock = clock;
    }

    public RateLimitDecision tryAcquire(String identity, Policy policy) {
        long limit = policy.localLimit();
        long window = policy.window().toMillis();
        long now = clock.millis();
        long windowStart = now - now % window;
        long untilNextWindow = windowStart + window - now;

        // The window start is part of the key, so a new window gets a new counter; the old one expires with the
        // cache entry (an entry written during a window is useless once that window is over).
        AtomicLong counter = cache(policy).get(identity + ":" + windowStart, key -> new AtomicLong());

        // Rejected requests are not counted, same as in Redis.
        long count;
        do {
            count = counter.get();
            if (count >= limit) {
                return new RateLimitDecision(false, limit, count, untilNextWindow, DecisionSource.LOCAL_FALLBACK);
            }
        } while (!counter.compareAndSet(count, count + 1));
        return new RateLimitDecision(true, limit, count + 1, 0, DecisionSource.LOCAL_FALLBACK);
    }

    /** This instance's fallback count for the caller in the current window, without counting anything. */
    public long currentCount(String identity, Policy policy) {
        long window = policy.window().toMillis();
        long now = clock.millis();
        Cache<String, AtomicLong> cache = counters.get(policy.name());
        AtomicLong counter = cache == null ? null : cache.getIfPresent(identity + ":" + (now - now % window));
        return counter == null ? 0 : counter.get();
    }

    private Cache<String, AtomicLong> cache(Policy policy) {
        return counters.computeIfAbsent(policy.name(), name -> Caffeine.newBuilder()
                .expireAfterWrite(policy.window())
                .maximumSize(MAX_CALLERS_PER_POLICY)
                .build());
    }
}
