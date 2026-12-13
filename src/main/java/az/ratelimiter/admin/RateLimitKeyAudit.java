package az.ratelimiter.admin;

import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;

/**
 * Looks for the one kind of rate-limit key that is a memory leak: a key without a TTL. Every rate-limit key belongs
 * to a window and is useless after it; the scripts always set an expiry. A key without one stays until Redis runs out
 * of memory, and with noeviction every write then fails (Q3).
 *
 * <p>SCAN, not KEYS: KEYS blocks Redis while it walks millions of keys, SCAN walks them in small steps.
 */
@Component
public class RateLimitKeyAudit {

    private static final int MAX_KEYS = 200_000;
    private static final int BATCH = 500;
    private static final int SAMPLE = 10;

    private final StringRedisTemplate redis;

    public RateLimitKeyAudit(StringRedisTemplate redis) {
        this.redis = redis;
    }

    public record Report(long keys, boolean truncated, long withoutTtl, List<String> withoutTtlSample,
                         Map<String, Long> byKind, String usedMemory) {
    }

    /** @param pattern e.g. {@code rate_limit:*}, or narrower to audit one caller's keys */
    public Report audit(String pattern) {
        List<String> keys = new ArrayList<>();
        boolean truncated = false;
        try (Cursor<String> cursor = redis.scan(ScanOptions.scanOptions().match(pattern).count(1000).build())) {
            while (cursor.hasNext()) {
                if (keys.size() == MAX_KEYS) {
                    truncated = true;
                    break;
                }
                keys.add(cursor.next());
            }
        }

        long withoutTtl = 0;
        List<String> sample = new ArrayList<>();
        Map<String, Long> byKind = new TreeMap<>();
        for (int from = 0; from < keys.size(); from += BATCH) {
            List<String> batch = keys.subList(from, Math.min(from + BATCH, keys.size()));
            // One round trip per batch instead of one per key.
            List<Object> ttls = redis.executePipelined((RedisCallback<Object>) connection -> {
                batch.forEach(key -> connection.keyCommands().pTtl(key.getBytes(StandardCharsets.UTF_8)));
                return null;
            });
            for (int i = 0; i < batch.size(); i++) {
                String key = batch.get(i);
                byKind.merge(kind(key), 1L, Long::sum);
                // -1: exists without expiry; -2: expired between SCAN and PTTL.
                if (ttls.get(i) instanceof Long ttl && ttl == -1) {
                    withoutTtl++;
                    if (sample.size() < SAMPLE) {
                        sample.add(key);
                    }
                }
            }
        }
        return new Report(keys.size(), truncated, withoutTtl, sample, byKind, usedMemory());
    }

    /** The structure a key holds, from its last part: fixed_window, sliding_log, budget, global, shard, ... */
    static String kind(String key) {
        if (key.startsWith("rate_limit:demo:")) {
            return "demo";
        }
        String[] parts = key.split(":");
        String last = parts[parts.length - 1];
        if (last.chars().allMatch(Character::isDigit) && parts.length > 1) {
            return parts[parts.length - 2];
        }
        return last;
    }

    private String usedMemory() {
        Properties info = redis.execute((RedisCallback<Properties>) connection -> serverInfo(connection));
        return info == null ? "?" : info.getProperty("used_memory_human", "?");
    }

    private static Properties serverInfo(RedisConnection connection) {
        return connection.serverCommands().info("memory");
    }
}
