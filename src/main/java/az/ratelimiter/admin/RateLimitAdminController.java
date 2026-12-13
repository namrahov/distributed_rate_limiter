package az.ratelimiter.admin;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * {@code GET /admin/rate-limit/keys}: how many rate-limit keys this region's Redis holds, of which kind, and whether
 * any of them has no TTL. Open like every endpoint here (no auth in this project); in production it belongs behind
 * an admin login.
 */
@RestController
@RequestMapping("/admin/rate-limit")
public class RateLimitAdminController {

    private final RateLimitKeyAudit audit;

    public RateLimitAdminController(RateLimitKeyAudit audit) {
        this.audit = audit;
    }

    @GetMapping("/keys")
    public RateLimitKeyAudit.Report keys(@RequestParam(defaultValue = "rate_limit:*") String pattern) {
        return audit.audit(pattern);
    }
}
