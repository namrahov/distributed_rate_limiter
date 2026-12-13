package az.ratelimiter.demo;

import az.ratelimiter.limiter.RedisRateLimiter;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.BiPredicate;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The race of Q7 made deterministic: two gateways (two {@link AtomicityVariants}, each with its own lock, like two
 * JVMs) both read count = 99 before either writes. A latch holds each request between its read and its write until
 * the other one has read too.
 */
@SpringBootTest
class AtomicityVariantsIT {

    @Autowired
    StringRedisTemplate redis;

    @Autowired
    RedisRateLimiter luaLimiter;

    @Test
    void naiveCheckThenIncrementLetsBothThroughAt99() throws Exception {
        String run = newRun();
        redis.opsForValue().set(AtomicityVariants.key("naive", run), "99", AtomicityVariants.WINDOW);

        assertThat(twoGatewaysAt99((gateway, r) -> gateway.naive(r), run)).isEqualTo(2);
        assertThat(redis.opsForValue().get(AtomicityVariants.key("naive", run))).isEqualTo("101");
    }

    @Test
    void synchronizedIsExactInOneJvm() throws Exception {
        AtomicityVariants gateway = new AtomicityVariants(redis, luaLimiter);
        String run = newRun();

        assertThat(parallel(150, () -> gateway.synchronizedNaive(run))).isEqualTo(AtomicityVariants.LIMIT);
    }

    @Test
    void synchronizedDoesNotHelpAcrossGateways() throws Exception {
        String run = newRun();
        redis.opsForValue().set(AtomicityVariants.key("synchronized", run), "99", AtomicityVariants.WINDOW);

        assertThat(twoGatewaysAt99((gateway, r) -> gateway.synchronizedNaive(r), run)).isEqualTo(2);
        assertThat(redis.opsForValue().get(AtomicityVariants.key("synchronized", run))).isEqualTo("101");
    }

    @Test
    void watchLetsOneThroughAndMakesTheOtherRetry() throws Exception {
        String run = newRun();
        redis.opsForValue().set(AtomicityVariants.key("watch", run), "99", AtomicityVariants.WINDOW);

        AtomicityVariants[] gateways = gateways();
        assertThat(atTheSameTime(gateways, (gateway, r) -> gateway.watch(r), run)).isEqualTo(1);
        assertThat(redis.opsForValue().get(AtomicityVariants.key("watch", run))).isEqualTo("100");
        // The loser's EXEC failed (the key changed after its WATCH); its retry read 100 and rejected.
        assertThat(gateways[0].watchRetries() + gateways[1].watchRetries()).isEqualTo(1);
    }

    @Test
    void everyVariantButNaiveIsExactUnderContentionInOneJvm() throws Exception {
        AtomicityVariants gateway = new AtomicityVariants(redis, luaLimiter);
        String run = newRun();

        assertThat(parallel(150, () -> gateway.watch(run))).isEqualTo(AtomicityVariants.LIMIT);
        assertThat(parallel(150, () -> gateway.lua(run))).isEqualTo(AtomicityVariants.LIMIT);
    }

    private long twoGatewaysAt99(BiPredicate<AtomicityVariants, String> check, String run) throws Exception {
        return atTheSameTime(gateways(), check, run);
    }

    private AtomicityVariants[] gateways() {
        return new AtomicityVariants[]{
                new AtomicityVariants(redis, luaLimiter), new AtomicityVariants(redis, luaLimiter)};
    }

    /** One request per gateway, both reading before either writes. */
    private static long atTheSameTime(AtomicityVariants[] gateways, BiPredicate<AtomicityVariants, String> check,
                                      String run) throws Exception {
        CountDownLatch bothRead = new CountDownLatch(gateways.length);
        for (AtomicityVariants gateway : gateways) {
            gateway.betweenReadAndWrite = () -> {
                bothRead.countDown();
                try {
                    bothRead.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            };
        }
        List<Callable<Boolean>> calls = new ArrayList<>();
        for (AtomicityVariants gateway : gateways) {
            calls.add(() -> check.test(gateway, run));
        }
        return countAllowed(calls, gateways.length);
    }

    private static long parallel(int requests, Callable<Boolean> call) throws Exception {
        List<Callable<Boolean>> calls = new ArrayList<>();
        for (int i = 0; i < requests; i++) {
            calls.add(call);
        }
        return countAllowed(calls, 16);
    }

    private static long countAllowed(List<Callable<Boolean>> calls, int threads) throws Exception {
        long allowed = 0;
        try (ExecutorService pool = Executors.newFixedThreadPool(threads)) {
            for (Future<Boolean> result : pool.invokeAll(calls)) {
                if (result.get()) {
                    allowed++;
                }
            }
        }
        return allowed;
    }

    private static String newRun() {
        return UUID.randomUUID().toString().substring(0, 8);
    }
}
