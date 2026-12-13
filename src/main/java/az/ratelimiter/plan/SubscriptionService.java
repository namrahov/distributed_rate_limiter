package az.ratelimiter.plan;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import tools.jackson.databind.json.JsonMapper;

import java.util.Optional;

/**
 * The subscription side: owns user_plan, the source of truth for plans.
 *
 * <p>Changing a plan and announcing the change happen in one database transaction (transactional outbox): the event
 * row commits together with the plan, or neither does. Sending to Kafka directly from here could not be atomic with
 * the commit: a crash between the two loses the event (gateways keep the old plan until their cache expires), or a
 * rollback after the send announces a change that never happened.
 */
@Service
public class SubscriptionService {

    private final JdbcClient jdbc;
    private final JsonMapper jsonMapper;
    private final PlanProperties properties;
    private final OutboxPublisher outbox;

    public SubscriptionService(JdbcClient jdbc, JsonMapper jsonMapper, PlanProperties properties,
                               OutboxPublisher outbox) {
        this.jdbc = jdbc;
        this.jsonMapper = jsonMapper;
        this.properties = properties;
        this.outbox = outbox;
    }

    @Transactional
    public PlanChanged changePlan(long userId, String plan) {
        long version = jdbc.sql("""
                        INSERT INTO user_plan (user_id, plan, version, updated_at) VALUES (:userId, :plan, 1, now())
                        ON CONFLICT (user_id) DO UPDATE
                            SET plan = EXCLUDED.plan, version = user_plan.version + 1, updated_at = now()
                        RETURNING version""")
                .param("userId", userId)
                .param("plan", plan)
                .query(Long.class)
                .single();

        PlanChanged event = new PlanChanged(userId, plan, version);
        jdbc.sql("INSERT INTO outbox_event (topic, event_key, payload) VALUES (:topic, :key, :payload)")
                .param("topic", properties.topic())
                // Keyed by user: all changes of one user go to one partition, in order.
                .param("key", Long.toString(userId))
                .param("payload", jsonMapper.writeValueAsString(
                        new PlanChangedEvent(userId, plan, version, System.currentTimeMillis())))
                .update();
        if (properties.publishAfterCommit()) {
            // The poller would pick the row up within 200 ms; gateways would limit by the old plan meanwhile. Send it
            // as soon as it is committed instead. Only after commit: an event for a change that is then rolled back
            // would announce a plan nobody has. If this send fails, the row is still there for the poller.
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    outbox.publishSoon();
                }
            });
        }
        return event;
    }

    /** The authoritative plan; empty for a user who never changed plan (they have the default one). */
    public Optional<PlanChanged> currentPlan(long userId) {
        return jdbc.sql("SELECT user_id, plan, version FROM user_plan WHERE user_id = :userId")
                .param("userId", userId)
                .query((rs, row) -> new PlanChanged(rs.getLong("user_id"), rs.getString("plan"), rs.getLong("version")))
                .optional();
    }
}
