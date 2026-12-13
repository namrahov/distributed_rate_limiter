package az.ratelimiter.observability;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.concurrent.ThreadLocalRandom;

import static org.assertj.core.api.Assertions.assertThat;

/** The investigation tools of Q12 on the running app: 429 body, metrics endpoint, inspect endpoint. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class ObservabilityIT {

    @LocalServerPort
    int port;

    private final HttpClient http = HttpClient.newHttpClient();
    private final long user = ThreadLocalRandom.current().nextLong(1_000_000_000L, 9_000_000_000L);

    @Test
    void rejectionCarriesItsReasonAndRequestIdAndShowsUpInMetricsAndInspect() throws Exception {
        for (int i = 0; i < 5; i++) {
            assertThat(login("req-" + i).statusCode()).isEqualTo(200);
        }
        HttpResponse<String> rejected = login("support-ticket-42");

        assertThat(rejected.statusCode()).isEqualTo(429);
        assertThat(rejected.headers().firstValue("X-Request-Id")).hasValue("support-ticket-42");
        assertThat(rejected.body()).contains("\"reason\":\"LIMIT_EXCEEDED\"", "\"requestId\":\"support-ticket-42\"");

        String metrics = get("/actuator/prometheus").body();
        assertThat(metrics).containsPattern(
                "ratelimit_decisions_total\\{[^}]*decision=\"rejected\"[^}]*policy=\"login\"[^}]*source=\"REDIS\"");
        assertThat(metrics).contains("ratelimit_config_info{config_version=");
        assertThat(metrics).contains("ratelimit_breaker_state{breaker=\"rate-limit-redis\"");
        assertThat(metrics).contains("ratelimit_check_seconds_bucket");

        String inspect = get("/admin/rate-limit/inspect?policy=login&user=" + user).body();
        assertThat(inspect).contains("\"identity\":\"user:" + user + "\"", "\"type\":\"zset\"", "\"entries\":5",
                "\"configVersion\":", "\"rate-limit-redis\":\"CLOSED\"");
    }

    private HttpResponse<String> login(String requestId) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/api/login"))
                .POST(HttpRequest.BodyPublishers.noBody())
                .header("X-User-Id", Long.toString(user))
                .header("X-Request-Id", requestId)
                .build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> get(String path) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).build(),
                HttpResponse.BodyHandlers.ofString());
    }
}
