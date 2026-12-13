package az.ratelimiter.limiter;

/**
 * Which part of the limiter made a decision. The first question when a 429 looks wrong (Q12): the shared Redis
 * count, or something that only approximates it.
 */
public enum DecisionSource {

    /** The shared count in the region's Redis: the normal case. */
    REDIS("LIMIT_EXCEEDED"),

    /** Tokens this instance leased earlier (hot-key protection, Q4); a rejection means the window is used up. */
    LEASE("LIMIT_EXCEEDED"),

    /** This instance's in-memory limit, because Redis could not answer (Q3). Approximate, per instance. */
    LOCAL_FALLBACK("FALLBACK_LIMIT"),

    /** The global coordinator's count (multi-region GLOBAL mode, Q5). */
    GLOBAL_COORDINATOR("LIMIT_EXCEEDED"),

    /** The budget this region took from the coordinator (DYNAMIC, Q5); a rejection: the global quota is gone. */
    REGIONAL_BUDGET("GLOBAL_QUOTA_EXHAUSTED"),

    /**
     * The region's fixed share of a global quota: STATIC mode, or any mode while the coordinator is unreachable (Q5).
     * A rejection can come although the caller has not used the global limit.
     */
    REGIONAL_SHARE("REGIONAL_SHARE_EXCEEDED");

    private final String rejectReason;

    DecisionSource(String rejectReason) {
        this.rejectReason = rejectReason;
    }

    /** Why a request was rejected when this source decided: what the 429 and the decision log say. */
    public String rejectReason() {
        return rejectReason;
    }
}
