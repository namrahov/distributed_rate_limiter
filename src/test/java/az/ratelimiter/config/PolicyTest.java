package az.ratelimiter.config;

import az.ratelimiter.config.RateLimitProperties.Policy;
import az.ratelimiter.limiter.Algorithm;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PolicyTest {

    @Test
    void leasingNeedsACounterAndFitsInTheLimit() {
        assertThatThrownBy(() -> policy(Algorithm.SLIDING_WINDOW_LOG, 100, 20, null))
                .hasMessageContaining("FIXED_WINDOW");
        assertThatThrownBy(() -> policy(Algorithm.FIXED_WINDOW, 10, 20, null))
                .hasMessageContaining("must not exceed the limit");
    }

    @Test
    void shardsSplitTheLimitWithoutRemainder() {
        assertThat(policy(Algorithm.FIXED_WINDOW, 100, null, 4).shardLimit()).isEqualTo(25);
        assertThat(policy(Algorithm.FIXED_WINDOW, 100, null, null).shards()).isEqualTo(1);
        assertThatThrownBy(() -> policy(Algorithm.FIXED_WINDOW, 100, null, 3))
                .hasMessageContaining("divisible");
        assertThatThrownBy(() -> policy(Algorithm.FIXED_WINDOW, 100, 20, 4))
                .hasMessageContaining("not both");
    }

    private static Policy policy(Algorithm algorithm, long limit, Integer leaseSize, Integer shards) {
        return new Policy("partner", "/api/partner/**", algorithm, limit, Duration.ofMinutes(1), null, null,
                leaseSize, shards);
    }
}
