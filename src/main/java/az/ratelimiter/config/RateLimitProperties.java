package az.ratelimiter.config;

import az.ratelimiter.limiter.Algorithm;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;
import java.util.List;

@Validated
@ConfigurationProperties("rate-limiter")
public record RateLimitProperties(@Valid List<Policy> policies) {

    public RateLimitProperties {
        policies = policies == null ? List.of() : List.copyOf(policies);
    }

    /**
     * One limit: at most {@code limit} requests per caller within {@code window} on the paths matching {@code path}.
     *
     * @param name part of the Redis key; identifies the endpoint independently of its URL
     * @param path a Spring path pattern, e.g. {@code /api/search} or {@code /api/orders/**}
     */
    public record Policy(
            @NotBlank @Pattern(regexp = "[a-z0-9-]+") String name,
            @NotBlank String path,
            @NotNull Algorithm algorithm,
            @Min(1) long limit,
            @NotNull Duration window) {

        public Policy {
            if (window != null && window.toMillis() < 1) {
                throw new IllegalArgumentException("rate-limiter policy '" + name + "': window must be at least 1 ms");
            }
        }
    }
}
