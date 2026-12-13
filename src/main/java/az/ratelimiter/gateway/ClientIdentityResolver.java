package az.ratelimiter.gateway;

import jakarta.servlet.http.HttpServletRequest;
import org.springframework.stereotype.Component;

import java.util.regex.Pattern;

/**
 * Decides whose quota a request uses.
 *
 * <ul>
 *   <li>Authenticated caller: {@code user:{id}}. Every user has an own quota, even when thousands of them share one
 *       office or mobile-carrier NAT address.</li>
 *   <li>Anonymous caller (e.g. login, before there is a user): {@code ip:{address}}. Here the IP is the only
 *       identity there is; its cost is that everyone behind one NAT shares the quota.</li>
 * </ul>
 *
 * <p>The user id comes from the {@code X-User-Id} header, a development stand-in for authentication (as in the
 * twitter project). With real auth it would come from a verified token: a client that can choose its own id can
 * also pick a fresh one for every request and never be limited.
 *
 * <p>The IP is the TCP peer address, not {@code X-Forwarded-For}: that header is written by the client and can be
 * anything unless a trusted proxy in front of the app overwrites it.
 */
@Component
public class ClientIdentityResolver {

    static final String USER_ID_HEADER = "X-User-Id";

    private static final Pattern USER_ID = Pattern.compile("[1-9][0-9]{0,18}");

    public String resolve(HttpServletRequest request) {
        String userId = request.getHeader(USER_ID_HEADER);
        if (userId != null && USER_ID.matcher(userId).matches()) {
            return "user:" + userId;
        }
        return "ip:" + request.getRemoteAddr();
    }
}
