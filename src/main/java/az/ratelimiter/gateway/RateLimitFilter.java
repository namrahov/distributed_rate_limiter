package az.ratelimiter.gateway;

import az.ratelimiter.config.RateLimitProperties.Policy;
import az.ratelimiter.limiter.RateLimitDecision;
import az.ratelimiter.limiter.RateLimitService;
import az.ratelimiter.limiter.RateLimiterUnavailableException;
import az.ratelimiter.plan.PlanLimits;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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

    private static final Logger log = LoggerFactory.getLogger(RateLimitFilter.class);

    private final PolicyMatcher policyMatcher;
    private final ClientIdentityResolver identityResolver;
    private final RateLimitService rateLimiter;
    private final PlanLimits planLimits;
    private final JsonMapper jsonMapper;

    public RateLimitFilter(PolicyMatcher policyMatcher, ClientIdentityResolver identityResolver,
                           RateLimitService rateLimiter, PlanLimits planLimits, JsonMapper jsonMapper) {
        this.policyMatcher = policyMatcher;
        this.identityResolver = identityResolver;
        this.rateLimiter = rateLimiter;
        this.planLimits = planLimits;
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

        String identity = identityResolver.resolve(request, matched.get());
        PlanLimits.Applied applied = planLimits.apply(matched.get(), identity, planVersionHint(request));
        Optional<Policy> policy = Optional.of(applied.policy());
        if (applied.plan() != null) {
            response.setHeader(PLAN_HEADER, applied.plan());
        }
        RateLimitDecision decision;
        try {
            decision = rateLimiter.tryAcquire(identity, policy.get());
        } catch (RateLimiterUnavailableException e) {
            log.debug("Refused {} on policy {}: {}", identity, policy.get().name(), e.getMessage());
            writeProblem(request, response, HttpStatus.SERVICE_UNAVAILABLE, e.retryAfterSeconds(),
                    "Rate limiting is temporarily unavailable for this endpoint. Retry after "
                            + e.retryAfterSeconds() + " s.");
            return;
        }

        response.setHeader(LIMIT_HEADER, Long.toString(decision.limit()));
        response.setHeader(REMAINING_HEADER, Long.toString(decision.remaining()));
        if (decision.allowed()) {
            chain.doFilter(request, response);
        } else {
            log.debug("Rejected {} on policy {} ({} {} per {}): count={}, retry in {} ms", identity,
                    policy.get().name(), policy.get().algorithm(), decision.limit(), policy.get().window(),
                    decision.count(), decision.retryAfterMs());
            // The plan in the message: after a downgrade, a user who was fine a minute ago sees why not now.
            String plan = applied.plan() == null ? "" : " on plan " + applied.plan();
            writeProblem(request, response, HttpStatus.TOO_MANY_REQUESTS, decision.retryAfterSeconds(),
                    "Rate limit of " + decision.limit() + " requests per " + policy.get().window().toSeconds()
                            + " s" + plan + " exceeded. Retry after " + decision.retryAfterSeconds() + " s.");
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

    private void writeProblem(HttpServletRequest request, HttpServletResponse response, HttpStatus status,
                              long retryAfterSeconds, String detail) throws IOException {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(status, detail);
        problem.setInstance(URI.create(request.getRequestURI()));

        response.setStatus(status.value());
        response.setHeader(HttpHeaders.RETRY_AFTER, Long.toString(retryAfterSeconds));
        response.setContentType(MediaType.APPLICATION_PROBLEM_JSON_VALUE);
        jsonMapper.writeValue(response.getOutputStream(), problem);
    }
}
