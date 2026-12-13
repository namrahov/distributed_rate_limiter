package az.ratelimiter.controller;

import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Arrays;
import java.util.Map;
import java.util.Queue;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;

/**
 * Stand-in for a payment provider that accepts at most 1000 calls per second from us, all users together. The same
 * call sits behind two limiters (see application.yml) so they can be compared: every call that gets through is
 * timestamped, and {@code GET /api/provider/stats} reports the most calls the provider saw within any one second.
 *
 * <p>Single-instance tool: each instance records only what passed through it.
 */
@RestController
@RequestMapping("/api/provider")
public class ProviderController {

    private final Map<String, Queue<Long>> calls = new ConcurrentHashMap<>();

    @PostMapping("/charge/{limiter}")
    public Map<String, String> charge(@PathVariable String limiter) {
        calls.computeIfAbsent(limiter, name -> new ConcurrentLinkedQueue<>()).add(System.nanoTime());
        return Map.of("status", "charged");
    }

    /** Not rate limited: no policy matches this path. */
    @GetMapping("/stats")
    public Map<String, Map<String, Long>> stats() {
        Map<String, Map<String, Long>> result = new TreeMap<>();
        calls.forEach((limiter, times) -> result.put(limiter, Map.of(
                "calls", (long) times.size(),
                "maxInAnySecond", maxWithin(times, TimeUnit.SECONDS.toNanos(1)))));
        return result;
    }

    @DeleteMapping("/stats")
    public void reset() {
        calls.clear();
    }

    /** The most timestamps inside any interval of length {@code span}: what a rolling-window provider would count. */
    static long maxWithin(Queue<Long> times, long span) {
        long[] sorted = times.stream().mapToLong(Long::longValue).toArray();
        Arrays.sort(sorted);
        long max = 0;
        int first = 0;
        for (int last = 0; last < sorted.length; last++) {
            while (sorted[last] - sorted[first] >= span) {
                first++;
            }
            max = Math.max(max, last - first + 1);
        }
        return max;
    }
}
