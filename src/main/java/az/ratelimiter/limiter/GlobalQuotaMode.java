package az.ratelimiter.limiter;

/**
 * How a limit that is global across regions (one quota per caller, wherever its requests land) is enforced when
 * every region has its own Redis next to its gateways and the regions are a long round trip apart.
 */
public enum GlobalQuotaMode {

    /**
     * Every request is counted in the global coordinator. Exact, but each request pays a cross-region round trip
     * (tens to hundreds of ms), far over a 5 ms budget, and the coordinator is in the path of every request.
     */
    GLOBAL,

    /**
     * Each region enforces a fixed share of the limit (e.g. us 40, eu 30, asia 30 of 100) in its own Redis. No
     * cross-region call at all; the price is fragmentation: a caller whose traffic comes from one region gets only
     * that region's share, although the other regions' quota sits unused.
     */
    STATIC,

    /**
     * Regions take the quota from the coordinator in batches when they need it, so it goes where the traffic is.
     * A cross-region call once per batch instead of per request. Budget a region took but did not spend before the
     * window ends is lost to the others.
     */
    DYNAMIC
}
