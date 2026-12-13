package az.ratelimiter.config;

import az.ratelimiter.config.RateLimitProperties.GlobalQuota;
import az.ratelimiter.config.RateLimitProperties.Policy;
import az.ratelimiter.limiter.Algorithm;
import az.ratelimiter.limiter.GlobalQuotaMode;
import az.ratelimiter.limiter.KeyBy;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;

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

    @Test
    void regionSharesArePercentagesOfTheLimit() {
        Policy policy = globalPolicy(new GlobalQuota(GlobalQuotaMode.STATIC, SHARES, null));
        assertThat(policy.regionShare("us")).isEqualTo(40);
        assertThat(policy.regionShare("asia")).isEqualTo(30);

        assertThatThrownBy(() -> new GlobalQuota(GlobalQuotaMode.STATIC, Map.of("us", 40, "eu", 30), null))
                .hasMessageContaining("adding up to 100");
        assertThatThrownBy(() -> new GlobalQuota(GlobalQuotaMode.DYNAMIC, SHARES, null))
                .hasMessageContaining("batch-size");
    }

    @Test
    void everyInstanceMustHaveAShareForItsRegion() {
        Policy policy = globalPolicy(new GlobalQuota(GlobalQuotaMode.DYNAMIC, SHARES, 10));
        assertThat(new RateLimitProperties(List.of(policy), null, "eu", null).region()).isEqualTo("eu");
        assertThatThrownBy(() -> new RateLimitProperties(List.of(policy), null, "africa", null))
                .hasMessageContaining("no share for this instance's region 'africa'");
    }

    private static final Map<String, Integer> SHARES = Map.of("us", 40, "eu", 30, "asia", 30);

    private static Policy globalPolicy(GlobalQuota globalQuota) {
        return new Policy("global", "/api/global/**", Algorithm.FIXED_WINDOW, 100, Duration.ofMinutes(1), null, null,
                null, null, globalQuota);
    }

    @Test
    void tokenBucketCapacityDefaultsToTheLimitAndBelongsOnlyToTokenBuckets() {
        assertThat(bucket(Algorithm.TOKEN_BUCKET, null).capacity()).isEqualTo(100);
        assertThat(bucket(Algorithm.TOKEN_BUCKET, 20L).capacity()).isEqualTo(20);
        assertThatThrownBy(() -> bucket(Algorithm.FIXED_WINDOW, 20L))
                .hasMessageContaining("only for algorithm TOKEN_BUCKET");
        assertThat(bucket(Algorithm.TOKEN_BUCKET, null).keyBy()).isEqualTo(KeyBy.CALLER);
    }

    private static Policy bucket(Algorithm algorithm, Long capacity) {
        return new Policy("search", "/api/search", algorithm, 100, Duration.ofMinutes(1), null, null, null, null,
                null, capacity, null);
    }

    private static Policy policy(Algorithm algorithm, long limit, Integer leaseSize, Integer shards) {
        return new Policy("partner", "/api/partner/**", algorithm, limit, Duration.ofMinutes(1), null, null,
                leaseSize, shards);
    }
}
