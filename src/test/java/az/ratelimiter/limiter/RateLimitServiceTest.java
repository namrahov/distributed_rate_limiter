package az.ratelimiter.limiter;

import az.ratelimiter.config.RateLimitProperties;
import az.ratelimiter.config.RateLimitProperties.Policy;
import az.ratelimiter.config.RedisCircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RateLimitServiceTest {

    private static final Policy LOGIN = new Policy("login", "/api/login", Algorithm.SLIDING_WINDOW_LOG, 5,
            Duration.ofMinutes(1), RedisFailurePolicy.FAIL_CLOSED, null, null, null);
    private static final Policy PAYMENT = new Policy("payment", "/api/payment", Algorithm.SLIDING_WINDOW_LOG, 10,
            Duration.ofMinutes(1), RedisFailurePolicy.LOCAL_LIMIT, 2L, null, null);

    private final FakeRedisLimiter redis = new FakeRedisLimiter();
    private final CircuitBreaker breaker = new RedisCircuitBreakerConfig().rateLimitRedisCircuitBreaker();
    private final RateLimitService service = new RateLimitService(redis, new TokenLeases(), null, new LocalRateLimiter(), breaker);

    @Test
    void usesRedisWhileItAnswers() {
        RateLimitDecision decision = service.tryAcquire("user:1", PAYMENT);
        assertThat(decision.allowed()).isTrue();
        assertThat(decision.limit()).isEqualTo(10);
    }

    @Test
    void failClosedPolicyRefusesWhenRedisIsDown() {
        redis.down = true;
        assertThatThrownBy(() -> service.tryAcquire("user:1", LOGIN))
                .isInstanceOf(RateLimiterUnavailableException.class)
                .satisfies(e -> assertThat(((RateLimiterUnavailableException) e).retryAfterSeconds()).isEqualTo(5));
    }

    @Test
    void localLimitPolicyFallsBackToThisInstancesLimitWhenRedisIsDown() {
        redis.down = true;
        assertThat(service.tryAcquire("user:1", PAYMENT).allowed()).isTrue();
        assertThat(service.tryAcquire("user:1", PAYMENT).allowed()).isTrue();
        RateLimitDecision third = service.tryAcquire("user:1", PAYMENT);
        assertThat(third.allowed()).isFalse();
        assertThat(third.limit()).isEqualTo(2);
        assertThat(third.source()).isEqualTo(DecisionSource.LOCAL_FALLBACK);
        assertThat(third.rejectReason()).isEqualTo("FALLBACK_LIMIT");
    }

    @Test
    void openBreakerStopsCallingRedis() {
        redis.down = true;
        for (int i = 0; i < 10; i++) {
            service.tryAcquire("user:" + i, PAYMENT);
        }
        assertThat(breaker.getState()).isEqualTo(CircuitBreaker.State.OPEN);

        int callsSoFar = redis.calls.get();
        for (int i = 0; i < 100; i++) {
            service.tryAcquire("user:" + i, PAYMENT);
        }
        assertThat(redis.calls.get()).isEqualTo(callsSoFar);
    }

    /** Answers like a healthy Redis with an empty log, or fails like an unreachable one. */
    private static final class FakeRedisLimiter extends RedisRateLimiter {
        final AtomicInteger calls = new AtomicInteger();
        volatile boolean down;

        FakeRedisLimiter() {
            super(null, new RateLimitProperties(List.of(), null), new RequestIds());
        }

        @Override
        public RateLimitDecision tryAcquire(String identity, Policy policy) {
            calls.incrementAndGet();
            if (down) {
                throw new RedisConnectionFailureException("Unable to connect to Redis");
            }
            return new RateLimitDecision(true, policy.limit(), 1, 0);
        }
    }
}
