package az.ratelimiter.plan;

import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/** {@code GET /admin/plan-propagation}: how long plan changes took to reach this gateway (p50/p95/p99/max). */
@RestController
@RequestMapping("/admin/plan-propagation")
public class PlanPropagationController {

    private final PropagationStats stats;

    public PlanPropagationController(PropagationStats stats) {
        this.stats = stats;
    }

    @GetMapping
    public Map<String, Long> summary() {
        return stats.summary();
    }

    @DeleteMapping
    public void reset() {
        stats.reset();
    }
}
