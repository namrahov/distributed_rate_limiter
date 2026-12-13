package az.ratelimiter.observability;

import az.ratelimiter.limiter.GlobalCoordinator;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Gauges for the state behind wrong 429s:
 * <ul>
 *   <li>{@code ratelimit_breaker_state}: 0 closed, 1 open, 2 half-open. Open means the fallbacks decide: rejections
 *       with reason FALLBACK_LIMIT (regional Redis) or REGIONAL_SHARE_EXCEEDED (coordinator).</li>
 *   <li>{@code ratelimit_config_info{config_version=...}} = 1: one series per version; more than one version across
 *       the gateways at once means they do not limit the same way.</li>
 * </ul>
 */
@Configuration
public class ObservabilityConfig {

    @Bean
    SmartInitializingSingleton rateLimitGauges(MeterRegistry meters, CircuitBreaker rateLimitRedisCircuitBreaker,
                                               GlobalCoordinator coordinator, ConfigVersion configVersion) {
        return () -> {
            breakerState(meters, rateLimitRedisCircuitBreaker);
            breakerState(meters, coordinator.breaker());
            Gauge.builder("ratelimit.config.info", () -> 1)
                    .description("The rate-limit configuration this gateway runs with")
                    .tag("config_version", configVersion.value())
                    .register(meters);
        };
    }

    private static void breakerState(MeterRegistry meters, CircuitBreaker breaker) {
        Gauge.builder("ratelimit.breaker.state", breaker, ObservabilityConfig::stateValue)
                .description("0 closed, 1 open, 2 half-open")
                .tag("breaker", breaker.getName())
                .register(meters);
    }

    static double stateValue(CircuitBreaker breaker) {
        return switch (breaker.getState()) {
            case CLOSED -> 0;
            case OPEN, FORCED_OPEN -> 1;
            case HALF_OPEN -> 2;
            default -> -1;
        };
    }
}
