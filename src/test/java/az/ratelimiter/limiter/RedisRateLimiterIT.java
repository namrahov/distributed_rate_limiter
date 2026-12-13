package az.ratelimiter.limiter;

import az.ratelimiter.config.RateLimitProperties.Policy;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Runs against the Redis from docker/docker-compose.yml: {@code ./gradlew integrationTest}. */
@SpringBootTest
class RedisRateLimiterIT {

    @Autowired
    RedisRateLimiter rateLimiter;

    @Autowired
    StringRedisTemplate redis;

    @Test
    void checkThatRunsAfterItsDeadlineCountsNothing() {
        for (Algorithm algorithm : Algorithm.values()) {
            Policy policy = policy(algorithm, 5, Duration.ofMinutes(1));
            String identity = newIdentity();
            long deadlineAlreadyPassed = System.currentTimeMillis() - 1_000;

            assertThatThrownBy(() -> rateLimiter.tryAcquire(identity, policy, deadlineAlreadyPassed))
                    .isInstanceOf(RedisClockSkewException.class);
            assertThat(redis.hasKey(RedisRateLimiter.key(identity, policy))).isFalse();
        }
    }

    @Test
    void leasesNeverHandOutMoreThanTheLimit() {
        Policy policy = new Policy("it-lease-" + UUID.randomUUID().toString().substring(0, 8), "/it",
                Algorithm.FIXED_WINDOW, 50, Duration.ofDays(1), null, null, 20, null);
        String identity = newIdentity();

        assertThat(rateLimiter.acquireLease(identity, policy).granted()).isEqualTo(20);
        assertThat(rateLimiter.acquireLease(identity, policy).granted()).isEqualTo(20);
        LeaseGrant last = rateLimiter.acquireLease(identity, policy);
        assertThat(last.granted()).isEqualTo(10);
        assertThat(last.windowExhausted()).isTrue();
        assertThat(rateLimiter.acquireLease(identity, policy).granted()).isZero();

        assertThat(redis.opsForValue().get(RedisRateLimiter.key(identity, policy))).isEqualTo("50");
        assertThat(redis.getExpire(RedisRateLimiter.key(identity, policy))).isPositive();
    }

    @Test
    void shardsEachEnforceTheirShareOfTheLimit() {
        Policy policy = new Policy("it-shard-" + UUID.randomUUID().toString().substring(0, 8), "/it",
                Algorithm.FIXED_WINDOW, 20, Duration.ofDays(1), null, null, null, 4);
        String identity = newIdentity();

        long allowed = 0;
        for (int i = 0; i < 200; i++) {
            if (rateLimiter.tryAcquire(identity, policy).allowed()) {
                allowed++;
            }
        }
        assertThat(allowed).isEqualTo(20);
        for (int shard = 0; shard < 4; shard++) {
            assertThat(redis.opsForValue().get(RedisRateLimiter.key(identity, policy, shard))).isEqualTo("5");
        }
    }

    @Test
    void parallelRequestsNeverPassMoreThanTheLimit_fixedWindow() throws Exception {
        // A day-long window: the test cannot straddle a window boundary.
        assertExactlyLimitPassUnderContention(policy(Algorithm.FIXED_WINDOW, 10, Duration.ofDays(1)));
    }

    @Test
    void parallelRequestsNeverPassMoreThanTheLimit_slidingWindowLog() throws Exception {
        assertExactlyLimitPassUnderContention(policy(Algorithm.SLIDING_WINDOW_LOG, 10, Duration.ofMinutes(1)));
    }

    @Test
    void slidingLogAllowsAgainOnceTheOldestRequestLeavesTheWindow() throws Exception {
        Policy policy = policy(Algorithm.SLIDING_WINDOW_LOG, 3, Duration.ofMillis(500));
        String identity = newIdentity();

        for (int i = 0; i < 3; i++) {
            assertThat(rateLimiter.tryAcquire(identity, policy).allowed()).isTrue();
        }
        RateLimitDecision rejected = rateLimiter.tryAcquire(identity, policy);
        assertThat(rejected.allowed()).isFalse();
        assertThat(rejected.retryAfterMs()).isBetween(1L, 500L);

        Thread.sleep(rejected.retryAfterMs() + 20);
        assertThat(rateLimiter.tryAcquire(identity, policy).allowed()).isTrue();
    }

    @Test
    void lowerLimitWaitsUntilEnoughRequestsLeaveTheWindow() {
        String identity = newIdentity();
        Policy high = policy(Algorithm.SLIDING_WINDOW_LOG, 10, Duration.ofMinutes(1));
        for (int i = 0; i < 8; i++) {
            rateLimiter.tryAcquire(identity, high);
        }

        // Same name, lower limit (a plan downgrade): the 8 requests already made still count.
        Policy low = new Policy(high.name(), high.path(), high.algorithm(), 3, high.window(), null, null,
                null, null);
        RateLimitDecision decision = rateLimiter.tryAcquire(identity, low);
        assertThat(decision.allowed()).isFalse();
        assertThat(decision.count()).isEqualTo(8);
        assertThat(decision.remaining()).isZero();
    }

    private void assertExactlyLimitPassUnderContention(Policy policy) throws Exception {
        String identity = newIdentity();
        int requests = 50;
        List<Callable<RateLimitDecision>> calls = new ArrayList<>();
        for (int i = 0; i < requests; i++) {
            calls.add(() -> rateLimiter.tryAcquire(identity, policy));
        }

        long allowed;
        try (ExecutorService pool = Executors.newFixedThreadPool(16)) {
            List<RateLimitDecision> decisions = new ArrayList<>();
            for (Future<RateLimitDecision> future : pool.invokeAll(calls)) {
                decisions.add(future.get());
            }
            allowed = decisions.stream().filter(RateLimitDecision::allowed).count();
            assertThat(decisions).filteredOn(d -> !d.allowed())
                    .allSatisfy(d -> assertThat(d.retryAfterMs()).isPositive());
        }
        assertThat(allowed).isEqualTo(policy.limit());
    }

    private static Policy policy(Algorithm algorithm, long limit, Duration window) {
        return new Policy("it-" + UUID.randomUUID().toString().substring(0, 8), "/it", algorithm, limit, window,
                null, null, null, null);
    }

    private static String newIdentity() {
        return "user:" + Math.abs(UUID.randomUUID().getMostSignificantBits());
    }
}
