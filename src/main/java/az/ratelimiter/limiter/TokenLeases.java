package az.ratelimiter.limiter;

import az.ratelimiter.config.RateLimitProperties.Policy;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;

/**
 * Local token leasing against hot keys. Instead of one Redis call per request, an instance takes a batch of tokens
 * (the lease) in one atomic call and spends them from memory. A key with 50 000 requests/s and leases of 20 costs
 * Redis about 2 500 calls/s.
 *
 * <p>The limit still holds globally: Redis never hands out more tokens than the limit, so all instances together
 * cannot allow more. The error goes only the other way. Tokens leased but not spent before the window ends (traffic
 * stopped, the instance crashed or restarted) are lost, and meanwhile other instances may be rejected although the
 * key's real traffic is below the limit. Worst case: instances x (lease size - 1) tokens per window. Hence the lease
 * size must stay small compared with limit / instances.
 *
 * <p>Once Redis answers that the window is used up, the instance remembers it and rejects locally until the window
 * ends: a key over its limit costs Redis nothing more. That is exact, because the counter never goes down within a
 * window.
 *
 * <p>The lease expires when Redis's window ends, measured on the local clock from the TTL Redis returned, so clock
 * differences between instances and Redis do not matter. (It may outlive the Redis window by the network delay,
 * i.e. by a millisecond or so.)
 */
@Component
public class TokenLeases {

    /** The Redis call that grants a lease; in production it goes through the circuit breaker. */
    @FunctionalInterface
    public interface LeaseSource {
        LeaseGrant acquire();
    }

    private static final long MAX_CALLERS_PER_POLICY = 100_000;

    private final Map<String, Cache<String, Holder>> holders = new ConcurrentHashMap<>();
    private final LongSupplier nanoClock;

    public TokenLeases() {
        this(System::nanoTime);
    }

    TokenLeases(LongSupplier nanoClock) {
        this.nanoClock = nanoClock;
    }

    /**
     * Decides a request from this instance's lease, calling {@code source} only when the lease is used up or expired.
     * Exceptions from {@code source} (Redis down, breaker open) propagate; the lease is left as it was.
     */
    public RateLimitDecision tryAcquire(String identity, Policy policy, LeaseSource source) {
        Holder holder = cache(policy).get(identity, key -> new Holder());

        // Hot path: no lock, no Redis.
        RateLimitDecision decision = holder.lease.decideLocally(nanoClock.getAsLong(), policy.limit());
        if (decision != null) {
            return decision;
        }

        // One thread per caller refills; the others wait and then use the new lease. Without the lock, 50 threads
        // finding an empty lease at once would each take a batch: 50 Redis calls and 50 x 20 tokens leased.
        holder.refill.lock();
        try {
            decision = holder.lease.decideLocally(nanoClock.getAsLong(), policy.limit());
            if (decision != null) {
                return decision;
            }
            LeaseGrant grant = source.acquire();
            holder.lease = new Lease(grant, nanoClock.getAsLong() + TimeUnit.MILLISECONDS.toNanos(grant.ttlMs()));
            decision = holder.lease.decideLocally(nanoClock.getAsLong(), policy.limit());
            // Only null if the window ended in the meantime; then this request does not get a token either.
            return decision != null ? decision
                    : new RateLimitDecision(false, policy.limit(), grant.count(), 1, DecisionSource.LEASE);
        } finally {
            holder.refill.unlock();
        }
    }

    private Cache<String, Holder> cache(Policy policy) {
        return holders.computeIfAbsent(policy.name(), name -> Caffeine.newBuilder()
                // A lease is worthless after its window; a caller idle that long has nothing worth keeping.
                .expireAfterAccess(policy.window())
                .maximumSize(MAX_CALLERS_PER_POLICY)
                .build());
    }

    private static final class Holder {
        final ReentrantLock refill = new ReentrantLock();
        volatile Lease lease = Lease.NONE;
    }

    private static final class Lease {

        static final Lease NONE = new Lease(new LeaseGrant(0, 0, 0, 0), Long.MIN_VALUE);

        final LeaseGrant grant;
        final AtomicLong tokens;
        final long expiresAtNanos;

        Lease(LeaseGrant grant, long expiresAtNanos) {
            this.grant = grant;
            this.tokens = new AtomicLong(grant.granted());
            this.expiresAtNanos = expiresAtNanos;
        }

        /**
         * @return the decision, or null when only Redis can decide (no lease, lease expired or used up while Redis
         *         still has tokens)
         */
        RateLimitDecision decideLocally(long nowNanos, long limit) {
            if (nowNanos - expiresAtNanos >= 0) {
                return null;
            }
            long left;
            do {
                left = tokens.get();
                if (left == 0) {
                    if (!grant.windowExhausted()) {
                        return null;
                    }
                    long retryMs = Math.max(1, TimeUnit.NANOSECONDS.toMillis(expiresAtNanos - nowNanos));
                    return new RateLimitDecision(false, limit, grant.count(), retryMs, DecisionSource.LEASE);
                }
            } while (!tokens.compareAndSet(left, left - 1));
            // Approximate: what Redis has not handed out yet plus this instance's unspent tokens. Leases held by
            // other instances are invisible here.
            return new RateLimitDecision(true, limit, grant.count() - (left - 1), 0, DecisionSource.LEASE);
        }
    }
}
