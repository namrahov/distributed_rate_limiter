package az.ratelimiter.limiter;

import az.ratelimiter.config.RateLimitProperties;
import az.ratelimiter.config.RateLimitProperties.GlobalQuota;
import az.ratelimiter.config.RateLimitProperties.Policy;
import az.ratelimiter.config.RedisCircuitBreakerConfig;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Two regions against real Redis servers from docker/docker-compose.yml: us (this app's regional Redis, 6382), eu
 * (6383) and the coordinator, reached directly on 6385 here (no Toxiproxy latency).
 */
@SpringBootTest(properties = "rate-limiter.coordinator.port=6385")
class GlobalQuotasIT {

    private static final Map<String, Integer> SHARES = Map.of("us", 40, "eu", 30, "asia", 30);

    private static LettuceConnectionFactory euConnection;
    private static LettuceConnectionFactory globalConnection;

    @Autowired
    GlobalQuotas us;

    @Autowired
    StringRedisTemplate usRedis;

    private GlobalQuotas eu;

    @BeforeAll
    static void connect() {
        euConnection = new LettuceConnectionFactory(new RedisStandaloneConfiguration("localhost", 6383));
        euConnection.afterPropertiesSet();
        euConnection.start();
        globalConnection = new LettuceConnectionFactory(new RedisStandaloneConfiguration("localhost", 6385));
        globalConnection.afterPropertiesSet();
        globalConnection.start();
    }

    @AfterAll
    static void disconnect() {
        euConnection.destroy();
        globalConnection.destroy();
    }

    @Autowired
    void createEuRegion(GlobalCoordinator coordinator) {
        eu = new GlobalQuotas(new StringRedisTemplate(euConnection),
                new RedisCircuitBreakerConfig().rateLimitRedisCircuitBreaker(), coordinator,
                new RateLimitProperties(List.of(), null, "eu", null));
    }

    @Test
    void staticModeGivesARegionOnlyItsShare() {
        Policy policy = policy(GlobalQuotaMode.STATIC);
        String user = newUser();

        assertThat(allowed(us, user, policy, 100)).isEqualTo(40);
        assertThat(allowed(eu, user, policy, 100)).isEqualTo(30);
    }

    @Test
    void dynamicModeLetsOneRegionUseTheWholeQuotaInBatches() {
        Policy policy = policy(GlobalQuotaMode.DYNAMIC);
        String user = newUser();

        assertThat(us.tryAcquire(user, policy).allowed()).isTrue();
        // One cross-region call took a batch of 10; 9 are left in the region.
        assertThat(globalCount(user, policy)).isEqualTo(10);
        assertThat(usRedis.opsForValue().get(GlobalQuotas.budgetKey(user, policy))).isEqualTo("9");

        assertThat(allowed(us, user, policy, 200)).isEqualTo(99);
        assertThat(globalCount(user, policy)).isEqualTo(100);
        // The region remembers that the quota is used up and stops asking the coordinator until the window ends.
        assertThat(usRedis.getExpire(GlobalQuotas.exhaustedKey(user, policy))).isPositive();
    }

    @Test
    void dynamicModeMovesTheQuotaToWhereTheTrafficIs() {
        Policy policy = policy(GlobalQuotaMode.DYNAMIC);
        String user = newUser();

        assertThat(allowed(us, user, policy, 60)).isEqualTo(60);
        assertThat(allowed(eu, user, policy, 60)).isEqualTo(40);
        assertThat(globalCount(user, policy)).isEqualTo(100);
    }

    @Test
    void budgetTakenButNotSpentIsLostToTheOtherRegions() {
        Policy policy = policy(GlobalQuotaMode.DYNAMIC);
        String user = newUser();

        // 55 requests take 6 batches: 5 tokens stay in us, unused.
        assertThat(allowed(us, user, policy, 55)).isEqualTo(55);
        assertThat(allowed(eu, user, policy, 60)).isEqualTo(40);
        assertThat(usRedis.opsForValue().get(GlobalQuotas.budgetKey(user, policy))).isEqualTo("5");
    }

    @Test
    void globalModeCountsEveryRequestInTheCoordinator() {
        Policy policy = policy(GlobalQuotaMode.GLOBAL);
        String user = newUser();

        assertThat(allowed(us, user, policy, 70)).isEqualTo(70);
        assertThat(allowed(eu, user, policy, 70)).isEqualTo(30);
        assertThat(globalCount(user, policy)).isEqualTo(100);
    }

    private long globalCount(String user, Policy policy) {
        return Long.parseLong(new StringRedisTemplate(globalConnection).opsForValue().get(GlobalCoordinator.key(user, policy)));
    }

    private static long allowed(GlobalQuotas region, String user, Policy policy, int requests) {
        long allowed = 0;
        for (int i = 0; i < requests; i++) {
            if (region.tryAcquire(user, policy).allowed()) {
                allowed++;
            }
        }
        return allowed;
    }

    static Policy policy(GlobalQuotaMode mode) {
        // A day-long window: the test cannot straddle a window boundary.
        return new Policy("it-global-" + UUID.randomUUID().toString().substring(0, 8), "/it", Algorithm.FIXED_WINDOW,
                100, Duration.ofDays(1), null, null, null, null,
                new GlobalQuota(mode, SHARES, mode == GlobalQuotaMode.DYNAMIC ? 10 : null));
    }

    static String newUser() {
        return "user:" + Math.abs(UUID.randomUUID().getMostSignificantBits());
    }
}
