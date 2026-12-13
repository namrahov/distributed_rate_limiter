package az.ratelimiter.config;

import az.ratelimiter.limiter.Algorithm;
import az.ratelimiter.limiter.RedisFailurePolicy;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;
import java.util.List;

/**
 * @param redisDeadline a limit check that starts in Redis later than this after it was sent changes nothing: the
 *                      caller has already timed out and answered the request without it. Must be longer than
 *                      {@code spring.data.redis.timeout}; the difference absorbs clock drift between app and Redis.
 */
@Validated
@ConfigurationProperties("rate-limiter")
public record RateLimitProperties(@Valid List<Policy> policies, Duration redisDeadline) {

    public RateLimitProperties {
        policies = policies == null ? List.of() : List.copyOf(policies);
        if (redisDeadline == null) {
            redisDeadline = Duration.ofMillis(200);
        }
    }

    /**
     * One limit: at most {@code limit} requests per caller within {@code window} on the paths matching {@code path}.
     *
     * @param name           part of the Redis key; identifies the endpoint independently of its URL
     * @param path           a Spring path pattern, e.g. {@code /api/search} or {@code /api/orders/**}
     * @param onRedisFailure what to do when Redis cannot answer; FAIL_CLOSED when not set, so that letting traffic
     *                       through without a limit is always a deliberate choice
     * @param localLimit     per-instance limit for {@link RedisFailurePolicy#LOCAL_LIMIT}
     * @param leaseSize      hot-key protection by token leasing: each instance takes this many tokens per Redis call
     *                       and spends them locally. FIXED_WINDOW only; not set = one Redis call per request
     * @param shards         hot-key protection by key sharding: the counter is split into this many keys, each with
     *                       {@code limit / shards}; a request uses a random one. Not set = 1 (no sharding)
     */
    public record Policy(
            @NotBlank @Pattern(regexp = "[a-z0-9-]+") String name,
            @NotBlank String path,
            @NotNull Algorithm algorithm,
            @Min(1) long limit,
            @NotNull Duration window,
            RedisFailurePolicy onRedisFailure,
            @Min(1) Long localLimit,
            @Min(1) Integer leaseSize,
            @Min(1) Integer shards) {

        public Policy {
            if (window != null && window.toMillis() < 1) {
                throw invalid(name, "window must be at least 1 ms");
            }
            if (onRedisFailure == null) {
                onRedisFailure = RedisFailurePolicy.FAIL_CLOSED;
            }
            if (onRedisFailure == RedisFailurePolicy.LOCAL_LIMIT && localLimit == null) {
                throw invalid(name, "on-redis-failure LOCAL_LIMIT needs a local-limit");
            }
            if (leaseSize != null) {
                if (algorithm != Algorithm.FIXED_WINDOW) {
                    // A lease is a number of tokens; a sliding log needs one timestamp per request.
                    throw invalid(name, "lease-size needs algorithm FIXED_WINDOW");
                }
                if (leaseSize > limit) {
                    throw invalid(name, "lease-size must not exceed the limit");
                }
            }
            if (shards == null) {
                shards = 1;
            }
            if (shards > 1) {
                if (limit % shards != 0) {
                    throw invalid(name, "limit must be divisible by shards, so no share is silently lost");
                }
                if (leaseSize != null) {
                    throw invalid(name, "use either lease-size or shards, not both");
                }
            }
        }

        /** The limit each shard enforces; the whole limit when the policy is not sharded. */
        public long shardLimit() {
            return limit / shards;
        }

        private static IllegalArgumentException invalid(String name, String problem) {
            return new IllegalArgumentException("rate-limiter policy '" + name + "': " + problem);
        }
    }
}
