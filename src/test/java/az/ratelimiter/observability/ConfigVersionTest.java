package az.ratelimiter.observability;

import az.ratelimiter.config.RateLimitProperties;
import az.ratelimiter.config.RateLimitProperties.Policy;
import az.ratelimiter.limiter.Algorithm;
import az.ratelimiter.plan.PlanProperties;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class ConfigVersionTest {

    @Test
    void sameConfigurationSameVersionWhateverTheMapOrder() {
        Map<String, Long> freeFirst = new LinkedHashMap<>();
        freeFirst.put("FREE", 100L);
        freeFirst.put("PRO", 1000L);
        Map<String, Long> proFirst = new LinkedHashMap<>();
        proFirst.put("PRO", 1000L);
        proFirst.put("FREE", 100L);

        assertThat(version(data(100, freeFirst), "gateway-a")).isEqualTo(version(data(100, proFirst), "gateway-b"));
    }

    @Test
    void anyLimitChangeChangesTheVersion() {
        Map<String, Long> plans = Map.of("FREE", 100L, "PRO", 1000L);
        assertThat(version(data(100, plans), "g")).isNotEqualTo(version(data(101, plans), "g"));
        assertThat(version(data(100, plans), "g"))
                .isNotEqualTo(version(data(100, Map.of("FREE", 100L, "PRO", 2000L)), "g"));
    }

    private static String version(Policy policy, String consumerGroup) {
        return ConfigVersion.of(new RateLimitProperties(List.of(policy), null),
                new PlanProperties("FREE", Duration.ofMinutes(5), "plan-changed", consumerGroup));
    }

    private static Policy data(long limit, Map<String, Long> planLimits) {
        return new Policy("data", "/api/data", Algorithm.FIXED_WINDOW, limit, Duration.ofMinutes(1), null, null,
                null, null, null, null, null, planLimits);
    }
}
