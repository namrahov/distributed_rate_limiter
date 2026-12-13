package az.ratelimiter.gateway;

import az.ratelimiter.config.RateLimitProperties.Policy;
import az.ratelimiter.limiter.RateLimitDecision;
import az.ratelimiter.limiter.RateLimitService;
import az.ratelimiter.limiter.RateLimiterUnavailableException;
import az.ratelimiter.observability.DecisionRecorder;
import az.ratelimiter.plan.PlanLimits;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.core.Ordered;
import org.springframework.core.annotation.Order;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.net.URI;
import java.util.Optional;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Plays the API gateway: every request passes here before any controller runs. A request over its limit is
 * answered with 429 right here and never reaches the backend; while the limiter itself is unavailable, a
 * FAIL_CLOSED endpoint answers 503.
 */
@Component
@Order(Ordered.HIGHEST_PRECEDENCE + 10)
public class RateLimitFilter extends OncePerRequestFilter {

    static final String LIMIT_HEADER = "X-RateLimit-Limit";
    static final String REMAINING_HEADER = "X-RateLimit-Remaining";
    static final String PLAN_HEADER = "X-RateLimit-Plan";
    static final String PLAN_VERSION_HEADER = "X-Plan-Version";
    static final String REQUEST_ID_HEADER = "X-Request-Id";

    private static final Pattern REQUEST_ID = Pattern.compile("[A-Za-z0-9._-]{1,64}");

    private final PolicyMatcher policyMatcher;
    private final ClientIdentityResolver identityResolver;
    private final RateLimitService rateLimiter;
    private final PlanLimits planLimits;
    private final DecisionRecorder recorder;
    private final JsonMapper jsonMapper;

    public RateLimitFilter(PolicyMatcher policyMatcher, ClientIdentityResolver identityResolver,
                           RateLimitService rateLimiter, PlanLimits planLimits, DecisionRecorder recorder,
                           JsonMapper jsonMapper) {
        this.policyMatcher = policyMatcher;
        this.identityResolver = identityResolver;
        this.rateLimiter = rateLimiter;
        this.planLimits = planLimits;
        this.recorder = recorder;
        this.jsonMapper = jsonMapper;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        Optional<Policy> matched = policyMatcher.match(request);
        if (matched.isEmpty()) {
            chain.doFilter(request, response);
            return;
        }

        String requestId = requestId(request);
        response.setHeader(REQUEST_ID_HEADER, requestId);
        String identity = identityResolver.resolve(request, matched.get());
        PlanLimits.Applied applied = planLimits.apply(matched.get(), identity, planVersionHint(request));
        Policy policy = applied.policy();
        if (applied.plan() != null) {
            response.setHeader(PLAN_HEADER, applied.plan());
        }
        DecisionRecorder.Context context =
                new DecisionRecorder.Context(requestId, request.getRequestURI(), policy, identity, applied.plan());

        RateLimitDecision decision;
        long start = System.nanoTime();
        try {
            decision = rateLimiter.tryAcquire(identity, policy);
        } catch (RateLimiterUnavailableException e) {
            recorder.unavailable(context);
            writeProblem(request, response, HttpStatus.SERVICE_UNAVAILABLE, e.retryAfterSeconds(),
                    "Rate limiting is temporarily unavailable for this endpoint. Retry after "
                            + e.retryAfterSeconds() + " s.", "FAIL_CLOSED", requestId);
            return;
        }
        recorder.decided(context, decision, System.nanoTime() - start);

        response.setHeader(LIMIT_HEADER, Long.toString(decision.limit()));
        response.setHeader(REMAINING_HEADER, Long.toString(decision.remaining()));
        if (decision.allowed()) {
            chain.doFilter(request, response);
        } else {
            // The plan in the message: after a downgrade, a user who was fine a minute ago sees why not now.
            String plan = applied.plan() == null ? "" : " on plan " + applied.plan();
            writeProblem(request, response, HttpStatus.TOO_MANY_REQUESTS, decision.retryAfterSeconds(),
                    "Rate limit of " + decision.limit() + " requests per " + policy.window().toSeconds()
                            + " s" + plan + " exceeded. Retry after " + decision.retryAfterSeconds() + " s.",
                    decision.rejectReason(), requestId);
        }
    }

    /**
     * The plan version the client says exists (returned to it by the plan change). Ignored when malformed: it can
     * only ever make the gateway read the database, never choose a plan.
     */
    private static Long planVersionHint(HttpServletRequest request) {
        String value = request.getHeader(PLAN_VERSION_HEADER);
        if (value == null || !value.matches("[1-9][0-9]{0,17}")) {
            return null;
        }
        return Long.parseLong(value);
    }

    /** The caller's (or a proxy's) request id if it is a sane one, otherwise a new one. */
    private static String requestId(HttpServletRequest request) {
        String given = request.getHeader(REQUEST_ID_HEADER);
        if (given != null && REQUEST_ID.matcher(given).matches()) {
            return given;
        }
        return UUID.randomUUID().toString();
    }

    /**
     * {@code reason} and {@code requestId} in the body: the reason tells the client (and support) whether it hit its
     * limit or a fallback; the request id finds the decision log line.
     */
    private void writeProblem(HttpServletRequest request, HttpServletResponse response, HttpStatus status,
                              long retryAfterSeconds, String detail, String reason, String requestId)
            throws IOException {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(status, detail);
        problem.setInstance(URI.create(request.getRequestURI()));
        problem.setProperty("reason", reason);
        problem.setProperty("requestId", requestId);

        response.setStatus(status.value());
        response.setHeader(HttpHeaders.RETRY_AFTER, Long.toString(retryAfterSeconds));
        response.setContentType(MediaType.APPLICATION_PROBLEM_JSON_VALUE);
        jsonMapper.writeValue(response.getOutputStream(), problem);
    }
}
