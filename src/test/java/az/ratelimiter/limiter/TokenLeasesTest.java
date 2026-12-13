package az.ratelimiter.limiter;

import az.ratelimiter.config.RateLimitProperties.Policy;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TokenLeasesTest {

    private static final long WINDOW_MS = 60_000;

    private final AtomicLong nanos = new AtomicLong();
    private final TokenLeases leases = new TokenLeases(nanos::get);

    @Test
    void oneRedisCallPerLease() {
        FakeRedis redis = new FakeRedis(1000);
        Policy policy = policy(1000, 20);

        for (int i = 0; i < 100; i++) {
            assertThat(leases.tryAcquire("api_key:a", policy, redis.source(policy)).allowed()).isTrue();
        }
        assertThat(redis.calls.get()).isEqualTo(5);
    }

    @Test
    void usedUpWindowIsRejectedLocallyUntilItEnds() {
        FakeRedis redis = new FakeRedis(30);
        Policy policy = policy(30, 20);

        long allowed = 0;
        for (int i = 0; i < 100; i++) {
            if (leases.tryAcquire("api_key:a", policy, redis.source(policy)).allowed()) {
                allowed++;
            }
        }
        assertThat(allowed).isEqualTo(30);
        // 20 tokens, then the last 10 (fewer than asked: window used up). The other 70 requests cost nothing.
        assertThat(redis.calls.get()).isEqualTo(2);

        RateLimitDecision rejected = leases.tryAcquire("api_key:a", policy, redis.source(policy));
        assertThat(rejected.allowed()).isFalse();
        assertThat(rejected.retryAfterMs()).isEqualTo(WINDOW_MS);

        // Next window: Redis is asked again.
        nanos.addAndGet(TimeUnit.MILLISECONDS.toNanos(WINDOW_MS));
        redis.newWindow();
        assertThat(leases.tryAcquire("api_key:a", policy, redis.source(policy)).allowed()).isTrue();
        assertThat(redis.calls.get()).isEqualTo(3);
    }

    @Test
    void concurrentRequestsShareOneRefillAndNeverExceedTheLimit() throws Exception {
        FakeRedis redis = new FakeRedis(300);
        Policy policy = policy(300, 20);
        List<Callable<Boolean>> calls = new ArrayList<>();
        for (int i = 0; i < 1000; i++) {
            calls.add(() -> leases.tryAcquire("api_key:a", policy, redis.source(policy)).allowed());
        }

        long allowed = 0;
        try (ExecutorService pool = Executors.newFixedThreadPool(16)) {
            for (Future<Boolean> result : pool.invokeAll(calls)) {
                if (result.get()) {
                    allowed++;
                }
            }
        }
        assertThat(allowed).isEqualTo(300);
        // 15 full leases + the one that finds the window used up.
        assertThat(redis.calls.get()).isEqualTo(16);
    }

    @Test
    void leasedTokensAreStillSpentWhileRedisIsDown() {
        FakeRedis redis = new FakeRedis(1000);
        Policy policy = policy(1000, 20);
        leases.tryAcquire("api_key:a", policy, redis.source(policy));

        redis.down = true;
        for (int i = 0; i < 19; i++) {
            assertThat(leases.tryAcquire("api_key:a", policy, redis.source(policy)).allowed()).isTrue();
        }
        assertThatThrownBy(() -> leases.tryAcquire("api_key:a", policy, redis.source(policy)))
                .isInstanceOf(RedisConnectionFailureException.class);
    }

    private static Policy policy(long limit, int leaseSize) {
        return new Policy("partner-data", "/api/partner/data", Algorithm.FIXED_WINDOW, limit,
                Duration.ofMillis(WINDOW_MS), null, null, leaseSize, null);
    }

    /** The fixed-window script's arithmetic: never grants more than what is left of the limit. */
    private static final class FakeRedis {
        final long limit;
        final AtomicInteger calls = new AtomicInteger();
        long count;
        volatile boolean down;

        FakeRedis(long limit) {
            this.limit = limit;
        }

        TokenLeases.LeaseSource source(Policy policy) {
            return () -> grant(policy.leaseSize());
        }

        synchronized LeaseGrant grant(long wanted) {
            calls.incrementAndGet();
            if (down) {
                throw new RedisConnectionFailureException("Unable to connect to Redis");
            }
            long granted = Math.min(wanted, limit - count);
            count += granted;
            return new LeaseGrant(wanted, granted, count, WINDOW_MS);
        }

        synchronized void newWindow() {
            count = 0;
        }
    }
}
