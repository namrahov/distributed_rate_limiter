package az.ratelimiter.plan;

import az.ratelimiter.config.RateLimitProperties.Policy;
import az.ratelimiter.limiter.Algorithm;
import az.ratelimiter.limiter.RedisFailurePolicy;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class PlanLimitsTest {

    private static final Policy DATA = new Policy("data", "/api/data", Algorithm.FIXED_WINDOW, 100,
            Duration.ofMinutes(1), RedisFailurePolicy.LOCAL_LIMIT, 50L, null, null, null, null, null,
            Map.of("FREE", 100L, "PRO", 1000L));

    private final PlanLimits limits = new PlanLimits(new PlanCache(new Plans(Map.of(1L, "PRO", 2L, "FREE")),
            new PlanProperties("FREE", Duration.ofMinutes(5), "plan-changed", "test")));

    @Test
    void userGetsTheLimitOfTheirPlanUnderTheSameName() {
        PlanLimits.Applied pro = limits.apply(DATA, "user:1");
        assertThat(pro.plan()).isEqualTo("PRO");
        assertThat(pro.policy().limit()).isEqualTo(1000);
        // Same name, so the same Redis key: what was used before the plan change still counts.
        assertThat(pro.policy().name()).isEqualTo(DATA.name());

        assertThat(limits.apply(DATA, "user:2").policy().limit()).isEqualTo(100);
    }

    @Test
    void localFallbackLimitScalesWithThePlan() {
        assertThat(limits.apply(DATA, "user:1").policy().localLimit()).isEqualTo(500);
        assertThat(limits.apply(DATA, "user:2").policy().localLimit()).isEqualTo(50);
    }

    @Test
    void callersWithoutAPlanKeepThePolicy() {
        PlanLimits.Applied anonymous = limits.apply(DATA, "ip:10.0.0.7");
        assertThat(anonymous.plan()).isNull();
        assertThat(anonymous.policy()).isSameAs(DATA);
    }

    private static final class Plans extends SubscriptionService {
        private final Map<Long, String> plans;

        Plans(Map<Long, String> plans) {
            super(null, null, null, null);
            this.plans = plans;
        }

        @Override
        public Optional<PlanChanged> currentPlan(long userId) {
            return Optional.ofNullable(plans.get(userId)).map(plan -> new PlanChanged(userId, plan, 1));
        }
    }
}
