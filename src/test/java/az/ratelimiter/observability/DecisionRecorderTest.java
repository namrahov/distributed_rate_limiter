package az.ratelimiter.observability;

import az.ratelimiter.config.RateLimitProperties;
import az.ratelimiter.config.RateLimitProperties.Policy;
import az.ratelimiter.limiter.Algorithm;
import az.ratelimiter.limiter.DecisionSource;
import az.ratelimiter.limiter.RateLimitDecision;
import az.ratelimiter.plan.PlanCache;
import az.ratelimiter.plan.PlanProperties;
import az.ratelimiter.plan.SubscriptionService;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@ExtendWith(OutputCaptureExtension.class)
class DecisionRecorderTest {

    private static final Policy LOGIN = new Policy("login", "/api/login", Algorithm.SLIDING_WINDOW_LOG, 5,
            Duration.ofMinutes(1), null, null, null, null);

    private final SimpleMeterRegistry meters = new SimpleMeterRegistry();
    private final PlanProperties planProperties =
            new PlanProperties("FREE", Duration.ofMinutes(5), "plan-changed", "test");
    private final DecisionRecorder recorder = new DecisionRecorder(meters,
            new PlanCache(new SubscriptionService(null, null, planProperties, null), planProperties),
            new ConfigVersion(new RateLimitProperties(List.of(LOGIN), null), planProperties), 8082);

    @Test
    void everyDecisionIsCountedOnlyOneRejectionPerSecondIsLogged(CapturedOutput output) throws Exception {
        var context = new DecisionRecorder.Context("req-1", "/api/login", LOGIN, "user:7", null);
        RateLimitDecision rejected = new RateLimitDecision(false, 5, 5, 30_000);

        recorder.decided(context, new RateLimitDecision(true, 5, 1, 0), 1_000_000);
        for (int i = 0; i < 10; i++) {
            recorder.decided(context, rejected, 1_000_000);
        }

        assertThat(meters.get("ratelimit.decisions").tag("decision", "rejected").tag("source", "REDIS")
                .tag("identity_type", "user").counter().count()).isEqualTo(10);
        assertThat(meters.get("ratelimit.decisions").tag("decision", "allowed").counter().count()).isEqualTo(1);
        assertThat(output.getOut().lines().filter(line -> line.contains("decision=REJECT")).count()).isEqualTo(1);
        assertThat(output.getOut()).contains("reason=LIMIT_EXCEEDED", "source=REDIS", "policy=login",
                "identity=user:7", "key=rate_limit:user:7:login:sliding_log", "limit=5", "count=5",
                "requestId=req-1", "configVersion=");

        Thread.sleep(1100);
        recorder.decided(context, rejected, 1_000_000);
        assertThat(output.getOut()).contains("suppressedSinceLast=9");
    }

    @Test
    void fallbackRejectionSaysSo(CapturedOutput output) {
        var context = new DecisionRecorder.Context("req-2", "/api/login", LOGIN, "ip:10.0.0.7", null);
        recorder.decided(context, new RateLimitDecision(false, 2, 2, 1000, DecisionSource.LOCAL_FALLBACK), 1);

        assertThat(output.getOut()).contains("reason=FALLBACK_LIMIT", "source=LOCAL_FALLBACK");
        assertThat(meters.get("ratelimit.decisions").tag("source", "LOCAL_FALLBACK").tag("identity_type", "ip")
                .counter().count()).isEqualTo(1);
    }
}
