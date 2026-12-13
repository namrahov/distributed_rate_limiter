package az.ratelimiter.limiter;

import org.springframework.stereotype.Component;

import java.security.SecureRandom;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Short unique ids for sliding-log entries: {@code <instance>.<sequence>} in base62, e.g. {@code k3Zq9w.1bX}.
 *
 * <p>The log needs one sorted-set member per request, and two requests must never share one (they would be stored
 * as a single entry, Q7). A UUID guarantees that with 36 characters. Per entry, and with 100 entries per caller and
 * millions of callers, those characters are most of the memory. Uniqueness within one caller's log is all that is
 * needed:
 * <ul>
 *   <li>the sequence makes ids unique within this instance (for 62^11 requests, i.e. forever);</li>
 *   <li>the instance part, random at every start, keeps instances and restarts apart: two instances collide with
 *       a probability of 1 in 62^6 (5.7 * 10^10), and even then only if their sequences meet in the same log within
 *       one window.</li>
 * </ul>
 */
@Component
public class RequestIds {

    private static final char[] BASE62 =
            "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz".toCharArray();
    private static final int INSTANCE_CHARS = 6;

    private final String instance;
    private final AtomicLong sequence = new AtomicLong();

    public RequestIds() {
        SecureRandom random = new SecureRandom();
        StringBuilder id = new StringBuilder(INSTANCE_CHARS);
        for (int i = 0; i < INSTANCE_CHARS; i++) {
            id.append(BASE62[random.nextInt(BASE62.length)]);
        }
        this.instance = id.toString();
    }

    public String next() {
        return instance + "." + base62(sequence.getAndIncrement());
    }

    static String base62(long value) {
        if (value == 0) {
            return "0";
        }
        StringBuilder digits = new StringBuilder();
        for (long rest = value; rest > 0; rest /= BASE62.length) {
            digits.append(BASE62[(int) (rest % BASE62.length)]);
        }
        return digits.reverse().toString();
    }
}
