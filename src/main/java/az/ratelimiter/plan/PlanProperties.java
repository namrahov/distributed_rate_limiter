package az.ratelimiter.plan;

import jakarta.validation.constraints.NotBlank;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.ConstructorBinding;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;

/**
 * @param defaultPlan         plan of users without a row, and of everyone while the database cannot be read
 * @param cacheTtl            how long a gateway trusts a cached plan without hearing about it; the net under lost
 *                            events
 * @param topic               Kafka topic of plan-change events
 * @param consumerGroup       this gateway's consumer group: must differ per gateway so that every gateway gets every
 *                            event
 * @param publishAfterCommit  send a plan change's event right after its transaction commits, instead of waiting for
 *                            the outbox poller's next run (which stays as the fallback)
 * @param hintRefreshInterval a client's X-Plan-Version hint forces a database read at most this often per user
 */
@Validated
@ConfigurationProperties("rate-limiter.plans")
public record PlanProperties(@NotBlank String defaultPlan, Duration cacheTtl, @NotBlank String topic,
                             @NotBlank String consumerGroup, Boolean publishAfterCommit,
                             Duration hintRefreshInterval) {

    @ConstructorBinding
    public PlanProperties {
        if (cacheTtl == null) {
            cacheTtl = Duration.ofMinutes(5);
        }
        if (publishAfterCommit == null) {
            publishAfterCommit = true;
        }
        if (hintRefreshInterval == null) {
            hintRefreshInterval = Duration.ofSeconds(1);
        }
    }

    public PlanProperties(String defaultPlan, Duration cacheTtl, String topic, String consumerGroup) {
        this(defaultPlan, cacheTtl, topic, consumerGroup, null, null);
    }
}
