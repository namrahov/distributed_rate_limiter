package az.ratelimiter.limiter;

import az.ratelimiter.config.RateLimitProperties.Policy;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.within;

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
    void slidingLogNeedsAUniqueMemberPerRequest() {
        // The log is a sorted set: a member is stored once. With a member that is not unique per request, e.g. the
        // arrival time in ms (two requests in the same ms collide) or, as here, a constant, requests overwrite each
        // other's entry instead of adding one: the count stays at 1 and the limit never bites.
        String key = "rate_limit:" + newIdentity() + ":it-member:sliding_log";
        long allowed = 0;
        for (int i = 0; i < 10; i++) {
            List<Long> result = redis.execute(Scripts.SLIDING_WINDOW_LOG, List.of(key), "60000", "3", "same-member",
                    Long.toString(System.currentTimeMillis() + 1_000));
            if (result.get(0) == 1) {
                allowed++;
            }
        }
        assertThat(allowed).isEqualTo(10);
        assertThat(redis.opsForZSet().zCard(key)).isEqualTo(1);

        // The real limiter adds a UUID per request: 3 of 10 pass.
        Policy policy = policy(Algorithm.SLIDING_WINDOW_LOG, 3, Duration.ofMinutes(1));
        String identity = newIdentity();
        long allowedWithUuid = 0;
        for (int i = 0; i < 10; i++) {
            if (rateLimiter.tryAcquire(identity, policy).allowed()) {
                allowedWithUuid++;
            }
        }
        assertThat(allowedWithUuid).isEqualTo(3);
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

    @Test
    void parallelRequestsNeverPassMoreThanTheLimit_slidingWindowCounter() throws Exception {
        // A day-long window and no previous window: the estimate is the exact count.
        assertExactlyLimitPassUnderContention(policy(Algorithm.SLIDING_WINDOW_COUNTER, 10, Duration.ofDays(1)));
    }

    @Test
    void parallelRequestsNeverPassMoreThanTheCapacity_tokenBucket() throws Exception {
        // 10 tokens per day: practically no refill during the test, so exactly the capacity passes.
        assertExactlyLimitPassUnderContention(policy(Algorithm.TOKEN_BUCKET, 10, Duration.ofDays(1)));
    }

    @Test
    void tokenBucketAllowsABurstThenRefillsAtItsRate() throws Exception {
        // 60 per minute = one token per second, bursts of up to 5.
        Policy policy = new Policy("it-bucket-" + UUID.randomUUID().toString().substring(0, 8), "/it",
                Algorithm.TOKEN_BUCKET, 60, Duration.ofMinutes(1), null, null, null, null, null, 5L, null);
        String identity = newIdentity();

        for (int i = 0; i < 5; i++) {
            assertThat(rateLimiter.tryAcquire(identity, policy).allowed()).isTrue();
        }
        RateLimitDecision empty = rateLimiter.tryAcquire(identity, policy);
        assertThat(empty.allowed()).isFalse();
        assertThat(empty.retryAfterMs()).isBetween(1L, 1000L);

        Thread.sleep(empty.retryAfterMs() + 50);
        assertThat(rateLimiter.tryAcquire(identity, policy).allowed()).isTrue();
        assertThat(rateLimiter.tryAcquire(identity, policy).allowed()).isFalse();
    }

    @Test
    void slidingCounterLetsMoreThanTheLimitThroughWhenThePreviousWindowWasFullAtItsEnd() {
        // Day-long windows; the previous one used all 100 requests. If they came in its last moments, all 100 are
        // still inside the rolling day now, so a strict limiter would allow nothing. The counter assumes they were
        // spread evenly and lets through as many as the part of the previous day that has slid out.
        long day = Duration.ofDays(1).toMillis();
        Policy policy = policy(Algorithm.SLIDING_WINDOW_COUNTER, 100, Duration.ofDays(1));
        String identity = newIdentity();
        long now = System.currentTimeMillis();
        long windowStart = now - now % day;
        redis.opsForHash().putAll(RedisRateLimiter.key(identity, policy),
                Map.of("start", Long.toString(windowStart - day), "curr", "100", "prev", "0"));
        redis.expire(RedisRateLimiter.key(identity, policy), Duration.ofDays(2));

        long allowed = 0;
        for (int i = 0; i < 200; i++) {
            if (rateLimiter.tryAcquire(identity, policy).allowed()) {
                allowed++;
            }
        }
        double elapsed = (double) (now - windowStart) / day;
        assertThat(allowed).isPositive().isCloseTo(Math.round(100 * elapsed), within(1L));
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
