package az.ratelimiter.admin;

import az.ratelimiter.config.RateLimitProperties;
import az.ratelimiter.config.RateLimitProperties.Policy;
import az.ratelimiter.gateway.ClientIdentityResolver;
import az.ratelimiter.limiter.GlobalCoordinator;
import az.ratelimiter.limiter.GlobalQuotas;
import az.ratelimiter.limiter.KeyBy;
import az.ratelimiter.limiter.LocalRateLimiter;
import az.ratelimiter.limiter.RedisRateLimiter;
import az.ratelimiter.observability.ConfigVersion;
import az.ratelimiter.observability.DecisionRecorder;
import az.ratelimiter.plan.PlanCache;
import az.ratelimiter.plan.PlanLimits;
import az.ratelimiter.plan.SubscriptionService;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * {@code GET /admin/rate-limit/inspect?policy=data&user=123} (or {@code &apiKey=...}, {@code &ip=...}): everything
 * this gateway knows about one caller and policy, in one answer. The last step of a wrong-429 investigation (Q12)
 * without a Redis shell: which key, what is in it and for how long, which plan and limit apply, what the fallback
 * has counted, whether a breaker is open, which configuration runs here. Reads only; counts nothing.
 */
@RestController
@RequestMapping("/admin/rate-limit/inspect")
public class RateLimitInspectController {

    private final RateLimitProperties properties;
    private final PlanLimits planLimits;
    private final PlanCache planCache;
    private final SubscriptionService subscriptions;
    private final StringRedisTemplate redis;
    private final LocalRateLimiter localLimiter;
    private final CircuitBreaker regionalBreaker;
    private final GlobalCoordinator coordinator;
    private final ConfigVersion configVersion;
    private final DecisionRecorder recorder;

    public RateLimitInspectController(RateLimitProperties properties, PlanLimits planLimits, PlanCache planCache,
                                      SubscriptionService subscriptions, StringRedisTemplate redis,
                                      LocalRateLimiter localLimiter, CircuitBreaker rateLimitRedisCircuitBreaker,
                                      GlobalCoordinator coordinator, ConfigVersion configVersion,
                                      DecisionRecorder recorder) {
        this.properties = properties;
        this.planLimits = planLimits;
        this.planCache = planCache;
        this.subscriptions = subscriptions;
        this.redis = redis;
        this.localLimiter = localLimiter;
        this.regionalBreaker = rateLimitRedisCircuitBreaker;
        this.coordinator = coordinator;
        this.configVersion = configVersion;
        this.recorder = recorder;
    }

    @GetMapping
    public Map<String, Object> inspect(@RequestParam String policy, @RequestParam(required = false) Long user,
                                       @RequestParam(required = false) String apiKey,
                                       @RequestParam(required = false) String ip) {
        Policy configured = properties.policies().stream()
                .filter(candidate -> candidate.name().equals(policy))
                .findFirst()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "No policy " + policy));
        String identity = identity(configured, user, apiKey, ip);

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("gateway", recorder.gateway());
        result.put("region", properties.region());
        result.put("configVersion", configVersion.value());
        result.put("identity", identity);

        PlanLimits.Applied applied = planLimits.apply(configured, identity);
        Policy effective = applied.policy();
        Map<String, Object> limit = new LinkedHashMap<>();
        limit.put("algorithm", effective.algorithm());
        limit.put("limit", effective.limit());
        limit.put("window", effective.window().toString());
        limit.put("plan", applied.plan());
        limit.put("onRedisFailure", effective.onRedisFailure());
        limit.put("localLimit", effective.localLimit());
        result.put("policy", limit);

        if (user != null && configured.planLimits() != null) {
            Map<String, Object> plan = new LinkedHashMap<>();
            plan.put("cachedHere", planCache.peek(user));
            plan.put("database", subscriptions.currentPlan(user).orElse(null));
            result.put("plan", plan);
        }

        result.put("redis", keys(identity, effective).stream().map(this::describe).toList());
        result.put("localFallbackCount", localLimiter.currentCount(identity, effective));
        result.put("breakers", Map.of(
                regionalBreaker.getName(), regionalBreaker.getState().name(),
                coordinator.breaker().getName(), coordinator.breaker().getState().name()));
        return result;
    }

    private static String identity(Policy policy, Long user, String apiKey, String ip) {
        if (policy.keyBy() == KeyBy.GLOBAL) {
            return "global";
        }
        if (user != null) {
            return "user:" + user;
        }
        if (apiKey != null) {
            return "api_key:" + ClientIdentityResolver.apiKeyId(apiKey);
        }
        if (ip != null) {
            return "ip:" + ip;
        }
        throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Give user, apiKey or ip");
    }

    /** The keys in this region's Redis that the policy uses for the caller. */
    private static List<String> keys(String identity, Policy policy) {
        List<String> keys = new ArrayList<>();
        if (policy.globalQuota() != null) {
            keys.add(GlobalQuotas.budgetKey(identity, policy));
            keys.add(GlobalQuotas.spentKey(identity, policy));
            keys.add(GlobalQuotas.exhaustedKey(identity, policy));
        } else if (policy.shards() > 1) {
            for (int shard = 0; shard < policy.shards(); shard++) {
                keys.add(RedisRateLimiter.key(identity, policy, shard));
            }
        } else {
            keys.add(RedisRateLimiter.key(identity, policy));
        }
        return keys;
    }

    private Map<String, Object> describe(String key) {
        Map<String, Object> entry = new LinkedHashMap<>();
        entry.put("key", key);
        try {
            String type = redis.type(key).code();
            entry.put("type", type);
            entry.put("ttlMs", redis.getExpire(key, TimeUnit.MILLISECONDS));
            switch (type) {
                case "string" -> entry.put("value", redis.opsForValue().get(key));
                case "hash" -> entry.put("fields", redis.opsForHash().entries(key));
                case "zset" -> {
                    entry.put("entries", redis.opsForZSet().zCard(key));
                    entry.put("oldestMs", score(redis.opsForZSet().rangeWithScores(key, 0, 0)));
                    entry.put("newestMs", score(redis.opsForZSet().rangeWithScores(key, -1, -1)));
                }
                default -> { }
            }
        } catch (DataAccessException e) {
            entry.put("error", "Redis unavailable: " + e.getMessage());
        }
        return entry;
    }

    private static Long score(Set<ZSetOperations.TypedTuple<String>> tuples) {
        return tuples == null || tuples.isEmpty() || tuples.iterator().next().getScore() == null
                ? null : tuples.iterator().next().getScore().longValue();
    }
}
