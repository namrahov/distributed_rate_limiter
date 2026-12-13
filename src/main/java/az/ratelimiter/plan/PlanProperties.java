package az.ratelimiter.plan;

import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;

/**
 * @param defaultPlan   plan of users without a row, and of everyone while the database cannot be read
 * @param cacheTtl      how long a gateway trusts a cached plan without hearing about it; the net under lost events
 * @param topic         Kafka topic of plan-change events
 * @param consumerGroup this gateway's consumer group: must differ per gateway so that every gateway gets every event
 */
@Validated
@ConfigurationProperties("rate-limiter.plans")
public record PlanProperties(@NotBlank String defaultPlan, Duration cacheTtl, @NotBlank String topic,
                             @NotBlank String consumerGroup) {

    public PlanProperties {
        if (cacheTtl == null) {
            cacheTtl = Duration.ofMinutes(5);
        }
    }
}
