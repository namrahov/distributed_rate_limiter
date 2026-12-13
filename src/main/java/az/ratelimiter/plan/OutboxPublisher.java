package az.ratelimiter.plan;

import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Moves committed outbox rows to Kafka. Runs on every instance; they share the work without blocking each other:
 *
 * <ol>
 *   <li>claim: a short UPDATE marks up to 100 unpublished rows as taken for 10 s. {@code FOR UPDATE SKIP LOCKED}
 *       lets two instances claim at the same moment, each getting different rows instead of waiting;</li>
 *   <li>send: outside any transaction, so no row lock is held while Kafka is slow;</li>
 *   <li>mark: sent rows get published_at. Rows of an instance that died after claiming become claimable again once
 *       their 10 s are up.</li>
 * </ol>
 *
 * <p>At least once: a crash between send and mark sends a row twice. Harmless here, consumers keep the highest version.
 */
@Component
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private record Row(long id, String topic, String key, String payload) {
    }

    private final JdbcClient jdbc;
    private final KafkaTemplate<String, String> kafka;

    /** One thread for publishing right after a commit; never blocks the request that committed. */
    private final ExecutorService immediate = Executors.newSingleThreadExecutor(
            Thread.ofVirtual().name("outbox-immediate").factory());
    private final AtomicBoolean immediateQueued = new AtomicBoolean();

    public OutboxPublisher(JdbcClient jdbc, KafkaTemplate<String, String> kafka) {
        this.jdbc = jdbc;
        this.kafka = kafka;
    }

    /**
     * Publishes as soon as possible, on another thread. Many commits in a burst share one run: a run started after
     * a commit claims that commit's row, so while one is queued another adds nothing.
     */
    public void publishSoon() {
        if (immediateQueued.compareAndSet(false, true)) {
            immediate.execute(() -> {
                immediateQueued.set(false);
                publish();
            });
        }
    }

    @PreDestroy
    void stop() {
        immediate.shutdown();
    }

    /** The poller: picks up whatever the immediate path did not publish (it failed, or the instance died). */
    @Scheduled(fixedDelay = 200)
    public void publish() {
        List<Row> rows = claim();
        for (Row row : rows) {
            try {
                kafka.send(row.topic(), row.key(), row.payload()).get(5, TimeUnit.SECONDS);
                jdbc.sql("UPDATE outbox_event SET published_at = now(), locked_until = NULL WHERE id = :id")
                        .param("id", row.id())
                        .update();
            } catch (Exception e) {
                // Left claimed: retried by whichever instance claims it after locked_until.
                log.warn("Outbox event {} not published (attempt will be retried): {}", row.id(), e.getMessage());
                if (e instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                return;
            }
        }
    }

    private List<Row> claim() {
        return jdbc.sql("""
                        UPDATE outbox_event SET locked_until = now() + interval '10 seconds', attempts = attempts + 1
                        WHERE id IN (
                            SELECT id FROM outbox_event
                            WHERE published_at IS NULL AND (locked_until IS NULL OR locked_until < now())
                            ORDER BY id
                            LIMIT 100
                            FOR UPDATE SKIP LOCKED)
                        RETURNING id, topic, event_key, payload""")
                .query((rs, n) -> new Row(rs.getLong("id"), rs.getString("topic"), rs.getString("event_key"),
                        rs.getString("payload")))
                .list()
                .stream()
                // RETURNING does not keep the subquery's order; per-user order needs it.
                .sorted((a, b) -> Long.compare(a.id(), b.id()))
                .toList();
    }
}
