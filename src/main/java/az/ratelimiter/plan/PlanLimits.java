package az.ratelimiter.plan;

import az.ratelimiter.config.RateLimitProperties.Policy;
import org.springframework.stereotype.Component;

/** Applies the caller's subscription plan to a policy with plan-limits. */
@Component
public class PlanLimits {

    private static final String USER_PREFIX = "user:";

    private final PlanCache plans;

    public PlanLimits(PlanCache plans) {
        this.plans = plans;
    }

    public record Applied(Policy policy, String plan) {
    }

    /**
     * @param identity the caller, as ClientIdentityResolver names it; only authenticated users ({@code user:<id>})
     *                 have a plan
     * @return the policy with the limit of the caller's plan, and the plan; the policy unchanged and no plan otherwise
     */
    public Applied apply(Policy policy, String identity) {
        return apply(policy, identity, null);
    }

    /**
     * @param planVersion the client's X-Plan-Version hint, if any (see {@link PlanCache#planOf(long, Long)})
     */
    public Applied apply(Policy policy, String identity, Long planVersion) {
        if (policy.planLimits() == null || !identity.startsWith(USER_PREFIX)) {
            return new Applied(policy, null);
        }
        String plan = plans.planOf(Long.parseLong(identity.substring(USER_PREFIX.length())), planVersion);
        Long limit = policy.planLimits().get(plan);
        return limit == null ? new Applied(policy, plan) : new Applied(policy.withLimit(limit), plan);
    }
}
