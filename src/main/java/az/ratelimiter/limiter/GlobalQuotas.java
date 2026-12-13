package az.ratelimiter.limiter;

import az.ratelimiter.config.RateLimitProperties;
import az.ratelimiter.config.RateLimitProperties.Policy;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

/**
 * Limits that are one quota across all regions ({@link GlobalQuotaMode}).
 *
 * <p>Every call to the region's own Redis goes through the regional circuit breaker and may throw like any other
 * regional call, so the endpoint's on-redis-failure policy still applies when the region's Redis is down. When only
 * the coordinator is unreachable, the region falls back to its static share and fragmentation is back until it
 * recovers. The global limit then holds roughly: in DYNAMIC mode a region allows at most max(its share, what it had
 * already spent in the window); in GLOBAL mode, which keeps no regional count, up to its share on top.
 */
@Component
public class GlobalQuotas {

    private static final Logger log = LoggerFactory.getLogger(GlobalQuotas.class);
    private static final int REFILL_ATTEMPTS = 3;

    private final StringRedisTemplate regional;
    private final CircuitBreaker regionalBreaker;
    private final GlobalCoordinator coordinator;
    private final String region;
    private final long deadlineMs;

    /** Striped locks: one refill per caller and instance at a time, without a lock object per caller. */
    private final ReentrantLock[] refillLocks = new ReentrantLock[64];

    public GlobalQuotas(StringRedisTemplate regional, CircuitBreaker regionalBreaker, GlobalCoordinator coordinator,
                        RateLimitProperties properties) {
        this.regional = regional;
        this.regionalBreaker = regionalBreaker;
        this.coordinator = coordinator;
        this.region = properties.region();
        this.deadlineMs = properties.redisDeadline().toMillis();
        for (int i = 0; i < refillLocks.length; i++) {
            refillLocks[i] = new ReentrantLock();
        }
    }

    public RateLimitDecision tryAcquire(String identity, Policy policy) {
        return switch (policy.globalQuota().mode()) {
            case GLOBAL -> global(identity, policy);
            case STATIC -> regionalShare(identity, policy);
            case DYNAMIC -> dynamic(identity, policy);
        };
    }

    private RateLimitDecision global(String identity, Policy policy) {
        try {
            return coordinator.tryAcquire(identity, policy);
        } catch (CoordinatorUnavailableException e) {
            return fallbackToShare(identity, policy, e);
        }
    }

    /**
     * This region's fixed share of the limit, counted in its own Redis. Uses the same "spent" counter as DYNAMIC, so
     * in a fallback the requests this region already allowed from its dynamic budget count against its share.
     */
    private RateLimitDecision regionalShare(String identity, Policy policy) {
        long share = policy.regionShare(region);
        List<Long> result = regionally(() -> Scripts.withDeadline(deadlineMs, deadline ->
                Scripts.fixedWindow(regional, spentKey(identity, policy), policy.window(), share, 1, deadline)));
        boolean allowed = result.get(0) == 1;
        return new RateLimitDecision(allowed, share, result.get(1), allowed ? 0 : result.get(2),
                DecisionSource.REGIONAL_SHARE);
    }

    private RateLimitDecision dynamic(String identity, Policy policy) {
        RateLimitDecision decision = takeFromBudget(identity, policy);
        if (decision != null) {
            return decision;
        }
        ReentrantLock lock = refillLocks[Math.floorMod((identity + policy.name()).hashCode(), refillLocks.length)];
        lock.lock();
        try {
            for (int attempt = 0; attempt < REFILL_ATTEMPTS; attempt++) {
                // Another thread of this instance may have refilled while we waited for the lock.
                decision = takeFromBudget(identity, policy);
                if (decision != null) {
                    return decision;
                }
                LeaseGrant grant;
                try {
                    grant = coordinator.grant(identity, policy);
                } catch (CoordinatorUnavailableException e) {
                    return fallbackToShare(identity, policy, e);
                }
                refill(identity, policy, grant);
            }
        } finally {
            lock.unlock();
        }
        // Other instances of the region spent every refill before this request got a token. Rare; try again soon.
        return new RateLimitDecision(false, policy.limit(), policy.limit(), 1000, DecisionSource.REGIONAL_BUDGET);
    }

    /** @return the decision, or null when the region's budget is empty and the coordinator must be asked */
    private RateLimitDecision takeFromBudget(String identity, Policy policy) {
        List<Long> result = regionally(() -> Scripts.withDeadline(deadlineMs, deadline ->
                Scripts.checkDeadline(regional.execute(Scripts.REGIONAL_TAKE,
                        List.of(budgetKey(identity, policy), spentKey(identity, policy),
                                exhaustedKey(identity, policy)),
                        Long.toString(deadline)))));
        // The count is this region's view: what the other regions spent is only known to the coordinator.
        return switch (result.get(0).intValue()) {
            case 1 -> new RateLimitDecision(true, policy.limit(), result.get(1), 0, DecisionSource.REGIONAL_BUDGET);
            case 0 -> new RateLimitDecision(false, policy.limit(), result.get(1), result.get(2),
                    DecisionSource.REGIONAL_BUDGET);
            default -> null;
        };
    }

    private void refill(String identity, Policy policy, LeaseGrant grant) {
        regionally(() -> regional.execute(Scripts.REGIONAL_REFILL,
                List.of(budgetKey(identity, policy), exhaustedKey(identity, policy)),
                Long.toString(grant.granted()), Long.toString(grant.ttlMs()),
                grant.windowExhausted() ? "1" : "0"));
    }

    private RateLimitDecision fallbackToShare(String identity, Policy policy, CoordinatorUnavailableException e) {
        log.debug("Policy {} in region {}: {}; using the static share", policy.name(), region, e.getMessage());
        return regionalShare(identity, policy);
    }

    private <T> T regionally(Supplier<T> call) {
        return regionalBreaker.executeSupplier(call);
    }

    /** Opens the regional connection and loads the regional scripts. */
    void warmUp(String identity, Policy policy) {
        for (int i = 0; i < 50; i++) {
            takeFromBudget(identity, policy);
            refill(identity, policy, new LeaseGrant(1, 1, 1, 1000));
        }
        regional.delete(List.of(budgetKey(identity, policy), spentKey(identity, policy),
                exhaustedKey(identity, policy)));
    }

    // One {hash tag} for the three keys of a caller and policy: the scripts touch them together, and a Redis Cluster
    // only allows that within one slot.
    public static String budgetKey(String identity, Policy policy) {
        return "rate_limit:{" + identity + ":" + policy.name() + "}:budget";
    }

    public static String spentKey(String identity, Policy policy) {
        return "rate_limit:{" + identity + ":" + policy.name() + "}:spent";
    }

    public static String exhaustedKey(String identity, Policy policy) {
        return "rate_limit:{" + identity + ":" + policy.name() + "}:global_exhausted";
    }
}
