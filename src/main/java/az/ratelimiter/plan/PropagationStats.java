package az.ratelimiter.plan;

import org.springframework.stereotype.Component;

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * How long plan changes took to reach this gateway: from the change in the subscription service to this gateway's
 * cache holding it. During that time, requests here are still limited by the old plan. Last 10 000 changes.
 *
 * <p>Both ends read the wall clock, so between machines the figure includes their clock difference; locally (one
 * machine) it does not.
 */
@Component
public class PropagationStats {

    private static final int CAPACITY = 10_000;

    private final long[] lagsMs = new long[CAPACITY];
    private long recorded;

    public synchronized void record(long lagMs) {
        lagsMs[(int) (recorded % CAPACITY)] = Math.max(0, lagMs);
        recorded++;
    }

    public synchronized Map<String, Long> summary() {
        int n = (int) Math.min(recorded, CAPACITY);
        long[] sorted = Arrays.copyOf(lagsMs, n);
        Arrays.sort(sorted);
        Map<String, Long> summary = new LinkedHashMap<>();
        summary.put("changes", (long) n);
        if (n > 0) {
            summary.put("p50Ms", percentile(sorted, 50));
            summary.put("p95Ms", percentile(sorted, 95));
            summary.put("p99Ms", percentile(sorted, 99));
            summary.put("maxMs", sorted[n - 1]);
        }
        return summary;
    }

    public synchronized void reset() {
        recorded = 0;
    }

    private static long percentile(long[] sorted, int percent) {
        int index = (int) Math.ceil(percent / 100.0 * sorted.length) - 1;
        return sorted[Math.max(0, index)];
    }
}
