package az.ratelimiter.demo;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;
import java.util.function.Predicate;

/**
 * {@code GET /demo/atomicity/{naive|synchronized|watch|lua}?run=<id>}: one limit check (100 per minute per run) with
 * the chosen implementation; 200 if allowed, 429 if not. Not behind the gateway filter: the check is the point here.
 * Use a fresh {@code run} for every experiment.
 */
@RestController
@RequestMapping("/demo/atomicity")
public class AtomicityDemoController {

    private final AtomicityVariants variants;

    public AtomicityDemoController(AtomicityVariants variants) {
        this.variants = variants;
    }

    @GetMapping("/{variant}")
    public ResponseEntity<Map<String, Object>> check(@PathVariable String variant, @RequestParam String run) {
        Predicate<String> check = switch (variant) {
            case "naive" -> variants::naive;
            case "synchronized" -> variants::synchronizedNaive;
            case "watch" -> variants::watch;
            case "lua" -> variants::lua;
            default -> null;
        };
        if (check == null) {
            return ResponseEntity.notFound().build();
        }
        boolean allowed = check.test(run);
        return ResponseEntity.status(allowed ? HttpStatus.OK : HttpStatus.TOO_MANY_REQUESTS)
                .body(Map.of("variant", variant, "allowed", allowed));
    }

    /** WATCH attempts that failed because another request changed the key in between, on this instance. */
    @GetMapping("/stats")
    public Map<String, Long> stats() {
        return Map.of("watchRetries", variants.watchRetries());
    }
}
