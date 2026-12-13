package az.ratelimiter.limiter;

/**
 * Tokens an instance took from Redis for one caller and window.
 *
 * @param requested tokens asked for (the lease size)
 * @param granted   tokens received; fewer than requested means Redis has none left for this window
 * @param count     the Redis counter after the grant, i.e. tokens handed out to all instances in this window
 * @param ttlMs     time until the window ends; the tokens are worthless after that
 */
public record LeaseGrant(long requested, long granted, long count, long ttlMs) {

    /** Redis gave out its last tokens: nothing more is coming until the window ends. */
    public boolean windowExhausted() {
        return granted < requested;
    }
}
