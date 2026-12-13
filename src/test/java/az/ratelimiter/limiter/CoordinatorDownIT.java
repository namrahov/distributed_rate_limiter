package az.ratelimiter.limiter;

import az.ratelimiter.config.RateLimitProperties.Policy;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import static org.assertj.core.api.Assertions.assertThat;

/** The coordinator is unreachable (nothing listens on its port); the regional Redis (6382) is fine. */
@SpringBootTest(properties = {"rate-limiter.coordinator.port=6399", "rate-limiter.coordinator.timeout=100ms"})
class CoordinatorDownIT {

    @Autowired
    GlobalQuotas us;

    @Test
    void everyModeFallsBackToTheRegionsStaticShare() {
        for (GlobalQuotaMode mode : GlobalQuotaMode.values()) {
            Policy policy = GlobalQuotasIT.policy(mode);
            String user = GlobalQuotasIT.newUser();

            long allowed = 0;
            for (int i = 0; i < 100; i++) {
                if (us.tryAcquire(user, policy).allowed()) {
                    allowed++;
                }
            }
            assertThat(allowed).as(mode.name()).isEqualTo(40);
        }
    }
}
