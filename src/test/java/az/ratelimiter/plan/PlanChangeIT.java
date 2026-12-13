package az.ratelimiter.plan;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.transaction.support.TransactionTemplate;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The whole path against the PostgreSQL and Kafka from docker/docker-compose.yml: plan change in the database,
 * outbox, Kafka, this gateway's cache, and the limit of the next request.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class PlanChangeIT {

    @LocalServerPort
    int port;

    @Autowired
    TransactionTemplate transactions;

    @Autowired
    SubscriptionService subscriptions;

    @Autowired
    PlanCache cache;

    @Autowired
    JdbcClient jdbc;

    @Autowired
    KafkaTemplate<String, String> kafka;

    @Autowired
    KafkaListenerEndpointRegistry listeners;

    private final HttpClient http = HttpClient.newHttpClient();
    private final long userId = ThreadLocalRandom.current().nextLong(1_000_000_000L, 9_000_000_000L);

    @BeforeEach
    void waitForTheListener() {
        // auto-offset-reset=latest: an event sent before the listener has its partitions would be skipped.
        await(() -> listeners.getListenerContainers().stream()
                .map(MessageListenerContainer::getAssignedPartitions)
                .anyMatch(partitions -> partitions != null && !partitions.isEmpty()));
    }

    @Test
    void upgradeReachesTheGatewayAndKeepsWhatWasAlreadyUsed() throws Exception {
        HttpResponse<String> before = get();
        assertThat(before.headers().firstValue("X-RateLimit-Plan")).hasValue("FREE");
        assertThat(before.headers().firstValue("X-RateLimit-Limit")).hasValue("100");
        get();

        PlanChanged change = subscriptions.changePlan(userId, "PRO");
        assertThat(change.version()).isEqualTo(1);
        await(() -> cache.peek(userId) != null && cache.peek(userId).version() == 1);

        HttpResponse<String> after = get();
        assertThat(after.headers().firstValue("X-RateLimit-Plan")).hasValue("PRO");
        assertThat(after.headers().firstValue("X-RateLimit-Limit")).hasValue("1000");
        // Same Redis key before and after: the 2 requests made on FREE still count (Q10).
        assertThat(after.headers().firstValue("X-RateLimit-Remaining")).hasValue("997");

        assertThat(jdbc.sql("SELECT count(*) FROM outbox_event WHERE event_key = :key AND published_at IS NOT NULL")
                .param("key", Long.toString(userId)).query(Long.class).single()).isEqualTo(1);
    }

    @Test
    void downgradeOverTheNewLimitIsRejectedAndToldWhy() throws Exception {
        subscriptions.changePlan(userId, "PRO");
        await(() -> cache.peek(userId) != null && cache.peek(userId).version() == 1);
        for (int i = 0; i < 150; i++) {
            assertThat(get().statusCode()).isEqualTo(200);
        }

        subscriptions.changePlan(userId, "FREE");
        await(() -> cache.peek(userId).version() == 2);

        HttpResponse<String> response = get();
        assertThat(response.statusCode()).isEqualTo(429);
        assertThat(response.headers().firstValue("X-RateLimit-Limit")).hasValue("100");
        assertThat(response.headers().firstValue("X-RateLimit-Remaining")).hasValue("0");
        assertThat(response.headers().firstValue("Retry-After")).isPresent();
        assertThat(response.body()).contains("on plan FREE");
    }

    @Test
    void clientThatSendsTheNewVersionGetsTheNewPlanOnItsVeryNextRequest() throws Exception {
        assertThat(get().headers().firstValue("X-RateLimit-Plan")).hasValue("FREE");

        // No waiting for the event: the version from the plan change goes along with the next request.
        PlanChanged change = subscriptions.changePlan(userId, "PRO");
        HttpResponse<String> next = http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port
                        + "/api/data"))
                .header("X-User-Id", Long.toString(userId))
                .header("X-Plan-Version", Long.toString(change.version()))
                .build(), HttpResponse.BodyHandlers.ofString());

        assertThat(next.headers().firstValue("X-RateLimit-Plan")).hasValue("PRO");
        assertThat(next.headers().firstValue("X-RateLimit-Limit")).hasValue("1000");
    }

    @Test
    void rolledBackChangeIsNeverAnnounced() throws Exception {
        assertThatThrownBy(() -> transactions.executeWithoutResult(status -> {
            subscriptions.changePlan(userId, "PRO");
            throw new IllegalStateException("payment failed after the plan was written");
        })).isInstanceOf(IllegalStateException.class);

        assertThat(subscriptions.currentPlan(userId)).isEmpty();
        assertThat(jdbc.sql("SELECT count(*) FROM outbox_event WHERE event_key = :key")
                .param("key", Long.toString(userId)).query(Long.class).single()).isZero();
        Thread.sleep(1000);
        assertThat(cache.peek(userId)).isNull();
    }

    @Test
    void lateOldEventDoesNotUndoANewerChange() throws Exception {
        subscriptions.changePlan(userId, "PRO");
        subscriptions.changePlan(userId, "FREE");
        await(() -> cache.peek(userId) != null && cache.peek(userId).version() == 2);

        // A duplicate of the first event arrives after the second (an outbox retry, a replay).
        kafka.send("plan-changed", Long.toString(userId),
                "{\"userId\":" + userId + ",\"plan\":\"PRO\",\"version\":1}").get();
        Thread.sleep(1500);

        assertThat(cache.peek(userId)).isEqualTo(new PlanChanged(userId, "FREE", 2));
        assertThat(get().headers().firstValue("X-RateLimit-Limit")).hasValue("100");
    }

    private HttpResponse<String> get() throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/data"))
                .header("X-User-Id", Long.toString(userId)).build(), HttpResponse.BodyHandlers.ofString());
    }

    private static void await(BooleanSupplier condition) {
        long end = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > end) {
                throw new AssertionError("condition not met within 15 s");
            }
            try {
                Thread.sleep(50);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new AssertionError(e);
            }
        }
    }
}
