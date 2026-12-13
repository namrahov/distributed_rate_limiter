package az.ratelimiter.controller;

import org.springframework.web.bind.annotation.GetMapping;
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

    @GetMapping("/search")
    public Map<String, Object> search(@RequestParam(defaultValue = "") String q) {
        return Map.of("query", q, "results", List.of());
    }
}
