package az.ratelimiter.plan;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Component;

/**
 * Each gateway's copy of users' plans, so the limit check does not read the database per request.
 *
 * <p>Two sources write into it: a database read on a miss, and plan-change events. They can arrive in any order, and
 * a slow database read can come back after a newer event:
 * <pre>
 *   t1  miss: read user_plan -> FREE v1 ...      (slow)
 *   t2  event PRO v2 -> cache = PRO v2
 *   t3  ... the read returns FREE v1             -> must not overwrite PRO v2
 * </pre>
 * Hence never a plain put or invalidate: every write is a compare-and-set on the version (keep the higher one), done
 * atomically per user by the map's {@code merge}. Whatever the order, the cache ends at the newest version it saw.
 *
 * <p>The TTL is the net for events that never arrive (consumer down, events lost): after it, the plan is read again
 * from the database.
 */
@Component
public class PlanCache {

    private static final Logger log = LoggerFactory.getLogger(PlanCache.class);

    private final Cache<Long, PlanChanged> plans;
    private final SubscriptionService subscriptions;
    private final String defaultPlan;

    public PlanCache(SubscriptionService subscriptions, PlanProperties properties) {
        this.subscriptions = subscriptions;
        this.defaultPlan = properties.defaultPlan();
        this.plans = Caffeine.newBuilder()
                .expireAfterWrite(properties.cacheTtl())
                .maximumSize(1_000_000)
                .build();
    }

    public String planOf(long userId) {
        PlanChanged cached = plans.getIfPresent(userId);
        if (cached != null) {
            return cached.plan();
        }
        PlanChanged loaded;
        try {
            // Version 0 for a user without a row: any real change (version >= 1) wins over it.
            loaded = subscriptions.currentPlan(userId).orElse(new PlanChanged(userId, defaultPlan, 0));
        } catch (DataAccessException e) {
            // Not cached: the next request tries the database again.
            log.warn("Plan of user {} unreadable, using {}: {}", userId, defaultPlan, e.getMessage());
            return defaultPlan;
        }
        return apply(loaded).plan();
    }

    /** From a plan-change event; returns what the cache holds afterwards. */
    public PlanChanged apply(PlanChanged update) {
        return plans.asMap().merge(update.userId(), update, PlanCache::newer);
    }

    /** What this gateway currently believes, without loading; for inspection. */
    public PlanChanged peek(long userId) {
        return plans.getIfPresent(userId);
    }

    static PlanChanged newer(PlanChanged current, PlanChanged update) {
        return update.version() > current.version() ? update : current;
    }
}
