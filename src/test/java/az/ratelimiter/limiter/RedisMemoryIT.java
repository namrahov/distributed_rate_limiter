package az.ratelimiter.limiter;

import az.ratelimiter.config.RateLimitProperties.Policy;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.connection.ValueEncoding;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.BiConsumer;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Q8: how much Redis memory one caller costs with each algorithm, measured with {@code MEMORY USAGE} on keys the real
 * scripts wrote, and what that means for 10 million callers. The table goes to build/redis-memory.md.
 */
@SpringBootTest
class RedisMemoryIT {

    private static final long CALLERS_AT_SCALE = 10_000_000;
    private static final RedisScript<Long> MEMORY_USAGE =
            RedisScript.of("return redis.call('MEMORY', 'USAGE', KEYS[1], 'SAMPLES', '0')", Long.class);

    @Autowired
    RedisRateLimiter rateLimiter;

    @Autowired
    StringRedisTemplate redis;

    private final List<String> rows = new ArrayList<>();

    @Test
    void memoryPerCallerByAlgorithm() throws Exception {
        Measurement fixed = measure("Fixed window, limit 100", Algorithm.FIXED_WINDOW, 100, 50, 100, this::viaLimiter);
        Measurement counter = measure("Sliding window counter, limit 100", Algorithm.SLIDING_WINDOW_COUNTER, 100, 50,
                100, this::viaLimiter);
        Measurement bucket = measure("Token bucket, capacity 100", Algorithm.TOKEN_BUCKET, 100, 50, 100,
                this::viaLimiter);
        Measurement logUuid = measure("Sliding log, limit 100, UUID members", Algorithm.SLIDING_WINDOW_LOG, 100, 100,
                100, this::viaScriptWithUuid);
        Measurement logShort = measure("Sliding log, limit 100, short ids", Algorithm.SLIDING_WINDOW_LOG, 100, 100, 100,
                this::viaLimiter);
        Measurement log1000 = measure("Sliding log, limit 1000, short ids", Algorithm.SLIDING_WINDOW_LOG, 1000, 10,
                1000, this::viaLimiter);
        write();

        // O(1) structures: a few dozen bytes beyond the key name.
        assertThat(fixed.bytesPerCaller()).isLessThan(150);
        assertThat(counter.bytesPerCaller()).isLessThan(200);
        assertThat(bucket.bytesPerCaller()).isLessThan(200);
        // One entry per request: an order of magnitude more, even in Redis's compact encoding.
        assertThat(logShort.bytesPerCaller()).isGreaterThan(10 * counter.bytesPerCaller());
        assertThat(logShort.encoding().raw()).isEqualTo("listpack");
        // The member is most of an entry: 10 instead of 36 characters saves a large part of the log.
        assertThat(logShort.bytesPerCaller()).isLessThan(logUuid.bytesPerCaller() * 7 / 10);
        // Over 128 entries Redis leaves the compact encoding: memory per entry jumps.
        assertThat(log1000.encoding().raw()).isEqualTo("skiplist");
        assertThat(log1000.bytesPerCaller() / 1000.0).isGreaterThan(2 * logShort.bytesPerCaller() / 100.0);
    }

    private record Measurement(long bytesPerCaller, ValueEncoding encoding) {
    }

    private Measurement measure(String label, Algorithm algorithm, long limit, int callers, int requestsPerCaller,
                                BiConsumer<String, Policy> request) throws Exception {
        // A day-long window: nothing expires or slides out while measuring.
        Policy policy = new Policy("mem-" + UUID.randomUUID().toString().substring(0, 6), "/mem", algorithm, limit,
                Duration.ofDays(1), null, null, null, null);
        List<String> identities = new ArrayList<>();
        List<Callable<Void>> work = new ArrayList<>();
        for (int c = 0; c < callers; c++) {
            String identity = "user:" + (100_000_000 + c);
            identities.add(identity);
            work.add(() -> {
                for (int r = 0; r < requestsPerCaller; r++) {
                    request.accept(identity, policy);
                }
                return null;
            });
        }
        try (ExecutorService pool = Executors.newFixedThreadPool(16)) {
            for (var result : pool.invokeAll(work)) {
                result.get();
            }
        }

        long total = 0;
        for (String identity : identities) {
            total += memoryUsage(RedisRateLimiter.key(identity, policy));
        }
        long perCaller = total / callers;
        ValueEncoding encoding = redis.execute((RedisCallback<ValueEncoding>) connection ->
                connection.keyCommands().encodingOf(bytes(RedisRateLimiter.key(identities.getFirst(), policy))));
        redis.delete(identities.stream().map(identity -> RedisRateLimiter.key(identity, policy)).toList());

        rows.add(String.format(Locale.ROOT, "| %s | %d | %s | %,d | %.1f GB |", label, requestsPerCaller,
                encoding.raw(), perCaller, perCaller * (double) CALLERS_AT_SCALE / 1e9));
        return new Measurement(perCaller, encoding);
    }

    private void viaLimiter(String identity, Policy policy) {
        rateLimiter.tryAcquire(identity, policy);
    }

    /** The sliding-log script as before Q8: a 36-character UUID per entry. */
    private void viaScriptWithUuid(String identity, Policy policy) {
        redis.execute(Scripts.SLIDING_WINDOW_LOG, List.of(RedisRateLimiter.key(identity, policy)),
                Long.toString(policy.window().toMillis()), Long.toString(policy.limit()),
                UUID.randomUUID().toString(), Long.toString(System.currentTimeMillis() + 1_000));
    }

    /** MEMORY USAGE with SAMPLES 0: every element counted, not estimated from a sample. */
    private long memoryUsage(String key) {
        // Through a script: Spring's generic execute() cannot map MEMORY's integer reply.
        Long bytes = redis.execute(MEMORY_USAGE, List.of(key));
        return bytes == null ? 0 : bytes;
    }

    private void write() throws IOException {
        List<String> lines = new ArrayList<>();
        lines.add("| Algorithm | Requests in window | Encoding | Bytes per caller | 10M callers |");
        lines.add("|---|---|---|---|---|");
        lines.addAll(rows);
        Path report = Path.of("build", "redis-memory.md");
        Files.write(report, lines, StandardCharsets.UTF_8);
        lines.forEach(System.out::println);
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
