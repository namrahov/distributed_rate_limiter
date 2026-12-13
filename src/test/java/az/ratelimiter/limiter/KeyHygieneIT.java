package az.ratelimiter.limiter;

import az.ratelimiter.admin.RateLimitKeyAudit;
import az.ratelimiter.config.RateLimitProperties.Policy;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/** Q8: what keeps rate-limit memory bounded, and the check that nothing escapes it. */
@SpringBootTest
class KeyHygieneIT {

    @Autowired
    RedisRateLimiter rateLimiter;

    @Autowired
    StringRedisTemplate redis;

    @Autowired
    RateLimitKeyAudit audit;

    @Test
    void activeCallersLogIsPrunedByScoreNotByItsTtl() throws Exception {
        // 5 per 300 ms, a request every ~15 ms for 1.5 s. The TTL is pushed forward by every accepted request, so it
        // never fires while the caller is active: only ZREMRANGEBYSCORE keeps the log at the limit.
        Policy policy = new Policy("it-prune-" + UUID.randomUUID().toString().substring(0, 6), "/it",
                Algorithm.SLIDING_WINDOW_LOG, 5, Duration.ofMillis(300), null, null, null, null);
        String identity = "user:" + Math.abs(UUID.randomUUID().getMostSignificantBits());
        String key = RedisRateLimiter.key(identity, policy);

        long allowed = 0;
        long maxEntries = 0;
        long minTtl = Long.MAX_VALUE;
        long end = System.nanoTime() + Duration.ofMillis(1500).toNanos();
        while (System.nanoTime() < end) {
            if (rateLimiter.tryAcquire(identity, policy).allowed()) {
                allowed++;
            }
            maxEntries = Math.max(maxEntries, redis.opsForZSet().zCard(key));
            minTtl = Math.min(minTtl, redis.getExpire(key, TimeUnit.MILLISECONDS));
            Thread.sleep(15);
        }

        assertThat(maxEntries).isLessThanOrEqualTo(5);
        assertThat(minTtl).as("the key never expired while in use").isPositive();
        assertThat(allowed).as("old entries slid out, so new requests kept passing").isGreaterThan(15);
    }

    @Test
    void everyAlgorithmLeavesOnlyKeysWithATtl() {
        String identity = "audit:" + UUID.randomUUID().toString().substring(0, 8);
        for (Algorithm algorithm : Algorithm.values()) {
            Policy policy = new Policy("it-audit-" + algorithm.keySuffix().replace('_', '-'), "/it", algorithm, 10,
                    Duration.ofMinutes(1), null, null, null, null);
            rateLimiter.tryAcquire(identity, policy);
        }
        Policy leased = new Policy("it-audit-lease", "/it", Algorithm.FIXED_WINDOW, 10, Duration.ofMinutes(1), null,
                null, 5, null);
        rateLimiter.acquireLease(identity, leased);
        Policy sharded = new Policy("it-audit-shard", "/it", Algorithm.FIXED_WINDOW, 10, Duration.ofMinutes(1), null,
                null, null, 2);
        rateLimiter.tryAcquire(identity, sharded);

        RateLimitKeyAudit.Report report = audit.audit("rate_limit:" + identity + ":*");
        assertThat(report.keys()).isEqualTo(Algorithm.values().length + 2);
        assertThat(report.withoutTtl()).isZero();
        assertThat(report.byKind()).containsKeys("fixed_window", "sliding_log", "sliding_counter", "token_bucket",
                "shard");
    }

    @Test
    void auditFindsAKeyWithoutTtl() {
        String key = "rate_limit:audit:" + UUID.randomUUID().toString().substring(0, 8) + ":leak:fixed_window";
        redis.opsForValue().set(key, "1");
        try {
            RateLimitKeyAudit.Report report = audit.audit(key);
            assertThat(report.withoutTtl()).isEqualTo(1);
            assertThat(report.withoutTtlSample()).containsExactly(key);
        } finally {
            redis.delete(key);
        }
    }
}
