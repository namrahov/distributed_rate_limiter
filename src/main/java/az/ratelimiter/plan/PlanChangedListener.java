package az.ratelimiter.plan;

import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.TopicBuilder;
import tools.jackson.databind.json.JsonMapper;

/**
 * Receives plan changes on every gateway. Broadcast comes from the consumer group: each gateway has its own
 * (rate-limiter.plans.consumer-group), so Kafka delivers every event to every group. In one shared group Kafka would
 * split the partitions between the gateways and each event would reach exactly one of them.
 *
 * <p>Cost of a group per start: each restart leaves an abandoned group behind; Kafka deletes its offsets after
 * offsets.retention.minutes (7 days by default).
 */
@Configuration
public class PlanChangedListener {

    private static final Logger log = LoggerFactory.getLogger(PlanChangedListener.class);

    private final PlanCache cache;
    private final JsonMapper jsonMapper;
    private final PropagationStats propagation;

    public PlanChangedListener(PlanCache cache, JsonMapper jsonMapper, PropagationStats propagation) {
        this.cache = cache;
        this.jsonMapper = jsonMapper;
        this.propagation = propagation;
    }

    @Bean
    NewTopic planChangedTopic(PlanProperties properties) {
        return TopicBuilder.name(properties.topic()).partitions(3).replicas(1).build();
    }

    @KafkaListener(topics = "${rate-limiter.plans.topic}", groupId = "${rate-limiter.plans.consumer-group}")
    public void onPlanChanged(String payload) {
        PlanChangedEvent message = jsonMapper.readValue(payload, PlanChangedEvent.class);
        PlanChanged event = message.change();
        PlanChanged now = cache.apply(event);
        if (now == event) {
            if (message.changedAtMillis() > 0) {
                propagation.record(System.currentTimeMillis() - message.changedAtMillis());
            }
            log.info("Plan of user {} is now {} (version {})", event.userId(), event.plan(), event.version());
        } else {
            log.info("Ignored plan event {} v{} for user {}: already at v{}", event.plan(), event.version(),
                    event.userId(), now.version());
        }
    }
}
