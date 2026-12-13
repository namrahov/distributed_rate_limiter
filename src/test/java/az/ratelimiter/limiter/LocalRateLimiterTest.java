package az.ratelimiter.limiter;

import az.ratelimiter.config.RateLimitProperties.Policy;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LocalRateLimiterTest {

    private static final Policy PAYMENT = new Policy("payment", "/api/payment", Algorithm.SLIDING_WINDOW_LOG, 10,
            Duration.ofMinutes(1), RedisFailurePolicy.LOCAL_LIMIT, 2L, null, null);

    @Test
    void allowsTheLocalLimitPerCallerAndWindow() {
        LocalRateLimiter limiter = new LocalRateLimiter(clockAt("2026-12-13T12:00:10Z"));

        assertThat(limiter.tryAcquire("user:1", PAYMENT).allowed()).isTrue();
        assertThat(limiter.tryAcquire("user:1", PAYMENT).allowed()).isTrue();
        RateLimitDecision third = limiter.tryAcquire("user:1", PAYMENT);
        assertThat(third.allowed()).isFalse();
        assertThat(third.limit()).isEqualTo(2);
        assertThat(third.retryAfterMs()).isEqualTo(50_000);

        assertThat(limiter.tryAcquire("user:2", PAYMENT).allowed()).isTrue();
    }

    @Test
    void nextWindowStartsFromZero() {
        MutableClock clock = new MutableClock(Instant.parse("2026-12-13T12:00:59Z"));
        LocalRateLimiter limiter = new LocalRateLimiter(clock);
        limiter.tryAcquire("user:1", PAYMENT);
        limiter.tryAcquire("user:1", PAYMENT);
        assertThat(limiter.tryAcquire("user:1", PAYMENT).allowed()).isFalse();

        clock.now = Instant.parse("2026-12-13T12:01:00Z");
        assertThat(limiter.tryAcquire("user:1", PAYMENT).allowed()).isTrue();
    }

    @Test
    void localLimitIsRequiredForLocalFallback() {
        assertThatThrownBy(() -> new Policy("payment", "/api/payment", Algorithm.SLIDING_WINDOW_LOG, 10,
                Duration.ofMinutes(1), RedisFailurePolicy.LOCAL_LIMIT, null, null, null))
                .hasMessageContaining("local-limit");
    }

    @Test
    void failureModeDefaultsToClosed() {
        Policy policy = new Policy("login", "/api/login", Algorithm.SLIDING_WINDOW_LOG, 5, Duration.ofMinutes(1),
                null, null, null, null);
        assertThat(policy.onRedisFailure()).isEqualTo(RedisFailurePolicy.FAIL_CLOSED);
    }

    private static Clock clockAt(String instant) {
        return Clock.fixed(Instant.parse(instant), ZoneOffset.UTC);
    }

    private static final class MutableClock extends Clock {
        Instant now;

        MutableClock(Instant now) {
            this.now = now;
        }

        @Override
        public Instant instant() {
            return now;
        }

        @Override
        public ZoneOffset getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }
    }
}
