package az.ratelimiter.gateway;

import az.ratelimiter.config.RateLimitProperties;
import az.ratelimiter.config.RateLimitProperties.Policy;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.server.PathContainer;
import org.springframework.http.server.RequestPath;
import org.springframework.stereotype.Component;
import org.springframework.web.util.pattern.PathPattern;
import org.springframework.web.util.pattern.PathPatternParser;

import java.util.List;
import java.util.Optional;

/**
 * Finds the policy for a request: the first configured policy whose path pattern matches.
 *
 * <p>Matching uses the same parser and path normalization as Spring MVC's request mapping (decoded segments,
 * {@code ;matrix} parameters ignored). Comparing raw URI strings instead would let {@code /api/%73earch} or
 * {@code /api/search;x} reach the search controller without being counted.
 */
@Component
public class PolicyMatcher {

    private record CompiledPolicy(PathPattern pattern, Policy policy) {
    }

    private final List<CompiledPolicy> policies;

    public PolicyMatcher(RateLimitProperties properties) {
        this.policies = properties.policies().stream()
                .map(policy -> new CompiledPolicy(PathPatternParser.defaultInstance.parse(policy.path()), policy))
                .toList();
    }

    public Optional<Policy> match(HttpServletRequest request) {
        PathContainer path = RequestPath.parse(request.getRequestURI(), request.getContextPath())
                .pathWithinApplication();
        return policies.stream()
                .filter(compiled -> compiled.pattern().matches(path))
                .map(CompiledPolicy::policy)
                .findFirst();
    }
}
