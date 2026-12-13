package az.ratelimiter.limiter;

/** Whose requests a policy counts together. */
public enum KeyBy {

    /** Each caller (user, API key or IP) has its own quota: protects the service from one caller. */
    CALLER,

    /**
     * All callers share one quota: protects something behind the service that has a limit of its own, e.g. a payment
     * provider that accepts at most 1000 calls per second from us in total, whoever the users are.
     */
    GLOBAL
}
