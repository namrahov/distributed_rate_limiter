package az.ratelimiter.plan;

import az.ratelimiter.config.RateLimitProperties;
import jakarta.validation.constraints.NotBlank;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

/**
 * Stand-in for the subscription service's API (billing would call it after a payment). Open like every endpoint
 * here; in production it is not reachable from outside.
 */
@RestController
@RequestMapping("/admin/users/{userId}/plan")
public class PlanAdminController {

    private final SubscriptionService subscriptions;
    private final PlanCache cache;
    private final Set<String> knownPlans = new TreeSet<>();

    public PlanAdminController(SubscriptionService subscriptions, PlanCache cache, RateLimitProperties limits,
                               PlanProperties plans) {
        this.subscriptions = subscriptions;
        this.cache = cache;
        knownPlans.add(plans.defaultPlan());
        limits.policies().stream()
                .filter(policy -> policy.planLimits() != null)
                .forEach(policy -> knownPlans.addAll(policy.planLimits().keySet()));
    }

    public record ChangePlan(@NotBlank String plan) {
    }

    @PutMapping
    public PlanChanged change(@PathVariable long userId, @RequestBody ChangePlan request) {
        if (!knownPlans.contains(request.plan())) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Unknown plan; known: " + knownPlans);
        }
        return subscriptions.changePlan(userId, request.plan());
    }

    /** The plan in the database next to what this gateway has cached (null: not cached here). */
    @GetMapping
    public Map<String, Object> show(@PathVariable long userId) {
        Map<String, Object> result = new HashMap<>();
        result.put("database", subscriptions.currentPlan(userId).orElse(null));
        result.put("thisGateway", cache.peek(userId));
        return result;
    }
}
