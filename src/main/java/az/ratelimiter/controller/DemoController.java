package az.ratelimiter.controller;

import az.ratelimiter.config.RateLimitProperties;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.Map;

/**
 * Stand-in backend behind the rate limiter. The endpoints do nothing real: they exist so the limits configured in
 * application.yml have something to protect.
 */
@RestController
@RequestMapping("/api")
public class DemoController {

    private final String region;

    public DemoController(RateLimitProperties properties) {
        this.region = properties.region();
    }

    @PostMapping("/login")
    public Map<String, String> login() {
        return Map.of("status", "logged-in");
    }

    @PostMapping("/payment")
    public Map<String, String> payment() {
        return Map.of("status", "accepted");
    }

    @GetMapping("/partner/data")
    public Map<String, Object> partnerData() {
        return Map.of("items", List.of());
    }

    @GetMapping("/partner/export")
    public Map<String, String> partnerExport() {
        return Map.of("status", "queued");
    }

    @GetMapping("/data")
    public Map<String, Object> data() {
        return Map.of("items", List.of());
    }

    @GetMapping("/search")
    public Map<String, Object> search(@RequestParam(defaultValue = "") String q) {
        return Map.of("query", q, "results", List.of());
    }

    /** Same endpoint three times, each under a different global-quota mode; answers which region served it. */
    @GetMapping("/global/{mode}")
    public Map<String, String> global(@PathVariable String mode) {
        return Map.of("mode", mode, "region", region);
    }
}
