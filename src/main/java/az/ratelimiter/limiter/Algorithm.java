package az.ratelimiter.limiter;

/**
 * How requests are counted. The key suffix keeps each algorithm's Redis data apart: switching a policy to another
 * algorithm must not run a sorted-set command against a counter string (WRONGTYPE).
 */
public enum Algorithm {

    /** One counter per caller and window, windows aligned to the clock. O(1) memory; 2x burst at a boundary. */
    FIXED_WINDOW("fixed_window"),

    /** One sorted-set entry per accepted request in the last window. Exact; memory grows with the limit. */
    SLIDING_WINDOW_LOG("sliding_log"),

    /**
     * Two counters (this window, the previous one) blended into an estimate of the last window. O(1) memory;
     * approximate: up to almost 2x the limit can pass in a rolling window when the previous window's traffic came
     * at its end.
     */
    SLIDING_WINDOW_COUNTER("sliding_counter"),

    /**
     * Up to {@code capacity} tokens, refilled at limit per window. Allows bursts after quiet periods; O(1) memory. Not
     * a strict rolling limit: capacity + limit requests can pass within one window.
     */
    TOKEN_BUCKET("token_bucket");

    private final String keySuffix;

    Algorithm(String keySuffix) {
        this.keySuffix = keySuffix;
    }

    public String keySuffix() {
        return keySuffix;
    }
}
