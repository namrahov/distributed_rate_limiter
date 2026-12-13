package az.ratelimiter.config;

import az.ratelimiter.limiter.Algorithm;
import az.ratelimiter.limiter.GlobalQuotaMode;
import az.ratelimiter.limiter.KeyBy;
import az.ratelimiter.limiter.RedisFailurePolicy;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * @param redisDeadline a limit check that starts in Redis later than this after it was sent changes nothing: the
 *                      caller has already timed out and answered the request without it. Must be longer than
 *                      {@code spring.data.redis.timeout}; the difference absorbs clock drift between app and Redis.
 * @param region        the region this instance serves; {@code spring.data.redis} points at that region's Redis
 * @param coordinator   the global quota coordinator, a Redis in one region that all regions reach
 */
@Validated
@ConfigurationProperties("rate-limiter")
public record RateLimitProperties(
        @Valid List<Policy> policies,
        Duration redisDeadline,
        @Pattern(regexp = "[a-z0-9-]+") String region,
        @Valid Coordinator coordinator) {

    @ConstructorBinding
    public RateLimitProperties {
        policies = policies == null ? List.of() : List.copyOf(policies);
        if (redisDeadline == null) {
            redisDeadline = Duration.ofMillis(200);
        }
        if (region == null) {
            region = "us";
        }
        if (coordinator == null) {
            coordinator = new Coordinator(null, null, null, null);
        }
        for (Policy policy : policies) {
            if (policy.globalQuota() != null && !policy.globalQuota().regionShares().containsKey(region)) {
                throw new IllegalArgumentException("rate-limiter policy '" + policy.name()
                        + "': region-shares has no share for this instance's region '" + region + "'");
            }
        }
    }

    public RateLimitProperties(List<Policy> policies, Duration redisDeadline) {
        this(policies, redisDeadline, null, null);
    }

    /**
     * @param timeout  per call; a cross-region round trip is slow even when healthy, so far above the regional one
     * @param deadline like {@code redis-deadline}, for calls to the coordinator
     */
    public record Coordinator(String host, Integer port, Duration timeout, Duration deadline) {

        public Coordinator {
            host = host == null ? "localhost" : host;
            port = port == null ? 6386 : port;
            timeout = timeout == null ? Duration.ofMillis(300) : timeout;
            deadline = deadline == null ? Duration.ofMillis(500) : deadline;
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
     * @param globalQuota    the limit is one quota across all regions; not set = each region enforces it on its own
     * @param capacity       TOKEN_BUCKET: how many requests a rested caller may send at once; not set = the limit
     * @param keyBy          whose requests are counted together; not set = each caller on its own
     * @param planLimits     limit per subscription plan for authenticated users, e.g. {FREE: 100, PRO: 1000}; others
     *                       (anonymous callers, unknown plans) get {@code limit}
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
            @Min(1) Integer shards,
            @Valid GlobalQuota globalQuota,
            @Min(1) Long capacity,
            KeyBy keyBy,
            Map<String, @Min(1) Long> planLimits) {

        @ConstructorBinding
        public Policy {
            if (window != null && window.toMillis() < 1) {
                throw invalid(name, "window must be at least 1 ms");
            }
            if (keyBy == null) {
                keyBy = KeyBy.CALLER;
            }
            if (capacity != null && algorithm != Algorithm.TOKEN_BUCKET) {
                throw invalid(name, "capacity is only for algorithm TOKEN_BUCKET");
            }
            if (capacity == null && algorithm == Algorithm.TOKEN_BUCKET) {
                capacity = limit;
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
                if (algorithm == Algorithm.TOKEN_BUCKET) {
                    throw invalid(name, "shards cannot split a token bucket's refill rate and burst");
                }
                if (leaseSize != null) {
                    throw invalid(name, "use either lease-size or shards, not both");
                }
            }
            if (planLimits != null) {
                planLimits = Map.copyOf(planLimits);
                if (leaseSize != null || shards > 1 || globalQuota != null || keyBy == KeyBy.GLOBAL) {
                    throw invalid(name, "plan-limits cannot be combined with lease-size, shards, global-quota or "
                            + "key-by GLOBAL");
                }
            }
            if (globalQuota != null) {
                if (algorithm != Algorithm.FIXED_WINDOW) {
                    throw invalid(name, "global-quota needs algorithm FIXED_WINDOW (quota is moved as token counts)");
                }
                if (leaseSize != null || shards > 1) {
                    throw invalid(name, "global-quota cannot be combined with lease-size or shards");
                }
                if (globalQuota.mode() == GlobalQuotaMode.DYNAMIC && globalQuota.batchSize() > limit) {
                    throw invalid(name, "global-quota batch-size must not exceed the limit");
                }
            }
        }

        /** Without hot-key or multi-region options. */
        public Policy(String name, String path, Algorithm algorithm, long limit, Duration window,
                      RedisFailurePolicy onRedisFailure, Long localLimit, Integer leaseSize, Integer shards) {
            this(name, path, algorithm, limit, window, onRedisFailure, localLimit, leaseSize, shards, null);
        }

        /** Without token-bucket capacity or key-by. */
        public Policy(String name, String path, Algorithm algorithm, long limit, Duration window,
                      RedisFailurePolicy onRedisFailure, Long localLimit, Integer leaseSize, Integer shards,
                      GlobalQuota globalQuota) {
            this(name, path, algorithm, limit, window, onRedisFailure, localLimit, leaseSize, shards, globalQuota,
                    null, null, null);
        }

        /** Without plan limits. */
        public Policy(String name, String path, Algorithm algorithm, long limit, Duration window,
                      RedisFailurePolicy onRedisFailure, Long localLimit, Integer leaseSize, Integer shards,
                      GlobalQuota globalQuota, Long capacity, KeyBy keyBy) {
            this(name, path, algorithm, limit, window, onRedisFailure, localLimit, leaseSize, shards, globalQuota,
                    capacity, keyBy, null);
        }

        /**
         * The same policy with another limit: the one of the caller's plan. Name and Redis key stay the same, so a
         * plan change keeps what the caller has already used in the window (Q10).
         *
         * <p>The local fallback limit scales with it: local-limit is configured for {@code limit}, and a PRO user
         * whose plan allows ten times as much should not drop to the FREE rate just because Redis is down.
         */
        public Policy withLimit(long newLimit) {
            Long scaledLocalLimit = localLimit == null ? null : Math.max(1, localLimit * newLimit / limit);
            return new Policy(name, path, algorithm, newLimit, window, onRedisFailure, scaledLocalLimit, leaseSize,
                    shards, globalQuota, capacity, keyBy, planLimits);
        }

        /** The limit each shard enforces; the whole limit when the policy is not sharded. */
        public long shardLimit() {
            return limit / shards;
        }

        /** This region's fixed part of the limit, used in STATIC mode and whenever the coordinator is unreachable. */
        public long regionShare(String region) {
            return limit * globalQuota.regionShares().get(region) / 100;
        }

        private static IllegalArgumentException invalid(String name, String problem) {
            return new IllegalArgumentException("rate-limiter policy '" + name + "': " + problem);
        }
    }

    /**
     * @param regionShares percent of the limit per region, adding up to 100: the quota in STATIC mode, and the
     *                     fallback in the other modes while the coordinator cannot be reached
     * @param batchSize    DYNAMIC: tokens a region takes from the coordinator per call
     */
    public record GlobalQuota(@NotNull GlobalQuotaMode mode, Map<String, Integer> regionShares,
                              @Min(1) Integer batchSize) {

        public GlobalQuota {
            if (regionShares == null || regionShares.isEmpty()) {
                throw new IllegalArgumentException("global-quota needs region-shares");
            }
            regionShares = Map.copyOf(regionShares);
            if (regionShares.values().stream().anyMatch(share -> share < 0)
                    || regionShares.values().stream().mapToInt(Integer::intValue).sum() != 100) {
                throw new IllegalArgumentException("global-quota region-shares must be percentages adding up to 100");
            }
            if (mode == GlobalQuotaMode.DYNAMIC && batchSize == null) {
                throw new IllegalArgumentException("global-quota mode DYNAMIC needs a batch-size");
            }
        }
    }
}
