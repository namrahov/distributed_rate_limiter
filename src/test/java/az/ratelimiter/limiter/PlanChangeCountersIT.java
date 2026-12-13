package az.ratelimiter.limiter;

import az.ratelimiter.config.RateLimitProperties.Policy;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Q10 against Redis: a plan change keeps the counter. For the counting algorithms, a PRO user (limit 50) who has made
 * 30 requests is downgraded to FREE (limit 10): rejected at once, told how long to wait, and let through after exactly
 * that. The token bucket keeps its tokens and only refills slower.
 * And the abuse a reset would allow, with a key that contains the plan.
 */
@SpringBootTest
class PlanChangeCountersIT {

    @Autowired
    RedisRateLimiter rateLimiter;

    @Test
    void downgradeFixedWindow_waitsForTheNextWindow() throws Exception {
        Duration window = Duration.ofSeconds(3);
        awaitWindowStart(window);
        RateLimitDecision rejected = downgradeAfter30(Algorithm.FIXED_WINDOW, window);
        // The count only drops when the window ends: all of its remaining time.
        assertThat(rejected.retryAfterMs()).isBetween(window.toMillis() - 1000, window.toMillis());
        assertAllowedAfterRetry(rejected);
    }

    @Test
    void downgradeSlidingLog_waitsUntilEnoughRequestsSlideOut() throws Exception {
        Duration window = Duration.ofSeconds(1);
        RateLimitDecision rejected = downgradeAfter30(Algorithm.SLIDING_WINDOW_LOG, window);
        // Until the 21st oldest of the 30 leaves the window: then 9 < 10 remain.
        assertThat(rejected.count()).isEqualTo(30);
        assertThat(rejected.retryAfterMs()).isBetween(1L, window.toMillis());
        assertAllowedAfterRetry(rejected);
    }

    @Test
    void downgradeSlidingCounter_waitsUntilTheEstimateDecays() throws Exception {
        Duration window = Duration.ofSeconds(1);
        awaitWindowStart(window);
        RateLimitDecision rejected = downgradeAfter30(Algorithm.SLIDING_WINDOW_COUNTER, window);
        // 30 in this window: in the next one the estimate is 30 * (1 - elapsed), below 10 after 70 % of it.
        assertThat(rejected.retryAfterMs()).isGreaterThan(window.toMillis() / 2);
        assertAllowedAfterRetry(rejected);
    }

    @Test
    void downgradeTokenBucket_refillsAtTheLowerRate() throws Exception {
        // Capacity 10 for both plans; PRO refills 50 per second, FREE 10.
        Policy base = policy(Algorithm.TOKEN_BUCKET, Duration.ofSeconds(1));
        String user = newUser();
        // Empty the bucket on PRO (the 10 tokens, plus what refills meanwhile at PRO's rate).
        assertThat(untilRejected(user, base.withLimit(50))).isGreaterThanOrEqualTo(10);

        // A bucket holds tokens, not a count: the plan change only changes how fast it refills. So no "rejected
        // until"; instead, for the next 500 ms of non-stop requests, FREE's 10 per second: about 5 pass. Not a fresh
        // bucket's burst of 10 (a reset), and not PRO's 25.
        long allowed = 0;
        long end = System.nanoTime() + Duration.ofMillis(500).toNanos();
        while (System.nanoTime() < end) {
            if (rateLimiter.tryAcquire(user, base.withLimit(10)).allowed()) {
                allowed++;
            }
        }
        assertThat(allowed).isBetween(3L, 7L);
    }

    @Test
    void planInTheKeyLetsAPlanSwitcherThroughTwice() {
        // FREE 10, PRO 100 per day. Our key: one counter whatever the plan. A key with the plan in it
        // (rate_limit:FREE:user:123): a fresh counter for every plan.
        Policy base = policy(Algorithm.FIXED_WINDOW, Duration.ofDays(1));
        Policy free = base.withLimit(10);
        Policy pro = base.withLimit(100);
        String suffix = UUID.randomUUID().toString().substring(0, 6);
        Policy riskyFree = rename(free, "data-free-" + suffix);
        Policy riskyPro = rename(pro, "data-pro-" + suffix);

        // PRO until rejected, downgrade, use FREE until rejected, upgrade again.
        String user = newUser();
        long ours = untilRejected(user, pro) + untilRejected(user, free) + untilRejected(user, pro);
        String other = newUser();
        long risky = untilRejected(other, riskyPro) + untilRejected(other, riskyFree) + untilRejected(other, riskyPro);

        assertThat(ours).isEqualTo(100);
        assertThat(risky).isEqualTo(110);
    }

    @Test
    void upgradeKeepsWhatWasUsed() {
        Policy base = policy(Algorithm.FIXED_WINDOW, Duration.ofDays(1));
        String user = newUser();
        // FREE (10): 9 used, then PRO (100): 91 more, not 100.
        for (int i = 0; i < 9; i++) {
            rateLimiter.tryAcquire(user, base.withLimit(10));
        }
        assertThat(untilRejected(user, base.withLimit(100))).isEqualTo(91);
    }

    private RateLimitDecision downgradeAfter30(Algorithm algorithm, Duration window) {
        Policy base = policy(algorithm, window);
        String user = newUser();
        for (int i = 0; i < 30; i++) {
            assertThat(rateLimiter.tryAcquire(user, base.withLimit(50)).allowed()).isTrue();
        }
        lastUser = user;
        lastFree = base.withLimit(10);
        RateLimitDecision decision = rateLimiter.tryAcquire(user, lastFree);
        assertThat(decision.allowed()).as("rejected right after the downgrade").isFalse();
        assertThat(decision.remaining()).isZero();
        return decision;
    }

    private String lastUser;
    private Policy lastFree;

    private void assertAllowedAfterRetry(RateLimitDecision rejected) throws InterruptedException {
        assertAllowedAfterRetry(rejected, lastUser, lastFree);
    }

    private void assertAllowedAfterRetry(RateLimitDecision rejected, String user, Policy policy)
            throws InterruptedException {
        Thread.sleep(rejected.retryAfterMs() + 30);
        assertThat(rateLimiter.tryAcquire(user, policy).allowed()).as("allowed once Retry-After has passed").isTrue();
    }

    private long untilRejected(String user, Policy policy) {
        long allowed = 0;
        while (rateLimiter.tryAcquire(user, policy).allowed()) {
            allowed++;
        }
        return allowed;
    }

    private static Policy policy(Algorithm algorithm, Duration window) {
        return new Policy("it-plan-" + UUID.randomUUID().toString().substring(0, 6), "/it", algorithm, 10, window,
                null, null, null, null, null, null, null, Map.of("FREE", 10L, "PRO", 50L));
    }

    private static Policy rename(Policy policy, String name) {
        return new Policy(name, policy.path(), policy.algorithm(), policy.limit(), policy.window(),
                policy.onRedisFailure(), policy.localLimit(), policy.leaseSize(), policy.shards(),
                policy.globalQuota(), policy.capacity(), policy.keyBy(), policy.planLimits());
    }

    /** Windows are aligned to the clock; start right after a boundary so 30 requests land in one window. */
    private static void awaitWindowStart(Duration window) throws InterruptedException {
        long size = window.toMillis();
        while (System.currentTimeMillis() % size > 50) {
            Thread.sleep(5);
        }
    }

    private static String newUser() {
        return "user:" + Math.abs(UUID.randomUUID().getMostSignificantBits());
    }
}
