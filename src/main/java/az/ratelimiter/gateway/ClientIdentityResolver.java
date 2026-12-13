package az.ratelimiter.gateway;

import az.ratelimiter.config.RateLimitProperties.Policy;
import az.ratelimiter.limiter.KeyBy;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.regex.Pattern;

/**
 * Decides whose quota a request uses.
 *
 * <ul>
 *   <li>Authenticated caller: {@code user:{id}}. Every user has an own quota, even when thousands of them share one
 *       office or mobile-carrier NAT address.</li>
 *   <li>API client (a partner's server, no user): {@code api_key:{id}}. One quota per key, whichever of the client's
 *       machines the requests come from. A busy key is exactly the "hot key" problem: all its traffic lands on one
 *       Redis key.</li>
 *   <li>Anonymous caller (e.g. login, before there is a user): {@code ip:{address}}. Here the IP is the only
 *       identity there is; its cost is that everyone behind one NAT shares the quota.</li>
 * </ul>
 *
 * <p>The user id comes from the {@code X-User-Id} header, a development stand-in for authentication (as in the
 * twitter project). With real auth it would come from a verified token: a client that can choose its own id can
 * also pick a fresh one for every request and never be limited. Likewise a real gateway would accept only API keys
 * it has issued; here any well-formed key gets a quota.
 *
 * <p>The API key is a secret, so it never goes into Redis or the logs as it is: its id is a SHA-256 prefix.
 *
 * <p>The IP is the TCP peer address, not {@code X-Forwarded-For}: that header is written by the client and can be
 * anything unless a trusted proxy in front of the app overwrites it.
 */
@Component
public class ClientIdentityResolver {

    static final String USER_ID_HEADER = "X-User-Id";
    static final String API_KEY_HEADER = "X-Api-Key";

    private static final Pattern USER_ID = Pattern.compile("[1-9][0-9]{0,18}");
    private static final Pattern API_KEY = Pattern.compile("[A-Za-z0-9_-]{16,128}");

    /**
     * {@code global} for a policy that counts all callers together ({@link KeyBy#GLOBAL}), otherwise the caller.
     */
    public String resolve(HttpServletRequest request, Policy policy) {
        return policy.keyBy() == KeyBy.GLOBAL ? "global" : resolve(request);
    }

    public String resolve(HttpServletRequest request) {
        String userId = request.getHeader(USER_ID_HEADER);
        if (userId != null && USER_ID.matcher(userId).matches()) {
            return "user:" + userId;
        }
        String apiKey = request.getHeader(API_KEY_HEADER);
        if (apiKey != null && API_KEY.matcher(apiKey).matches()) {
            return "api_key:" + apiKeyId(apiKey);
        }
        return "ip:" + request.getRemoteAddr();
    }

    public static String apiKeyId(String apiKey) {
        try {
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(apiKey.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash, 0, 8);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is required on every Java platform", e);
        }
    }
}
