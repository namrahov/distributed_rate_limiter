package az.ratelimiter.observability;

import az.ratelimiter.config.RateLimitProperties.Policy;
import az.ratelimiter.limiter.RateLimitDecision;
import az.ratelimiter.limiter.RedisRateLimiter;
import az.ratelimiter.plan.PlanCache;
import az.ratelimiter.plan.PlanChanged;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * Makes every limit decision visible, for the "why did I get a 429?" investigation (Q12).
 *
 * <ul>
 *   <li><b>Metrics</b> for every decision: {@code ratelimit_decisions_total} by policy, decision, source, plan and
 *       identity type, and {@code ratelimit_check_seconds} (the time the check took). The dashboard's first answers:
 *       since when, which endpoint, which plan, which gateway, and whether the rejections come from the real count or
 *       from a fallback. No user id or IP as a label: one time series per user would overwhelm the metrics store.</li>
 *   <li><b>A decision log line</b> for every rejection (and every refusal because the limiter is unavailable): the
 *       exact key, limit, count, window, plan and its version, source, reason, config version, gateway and request
 *       id. The request id is also in the 429 response, so a user's complaint leads to the line. At most one line per
 *       caller and policy per second, with the number of lines left out: a client hammering a limit must not flood the
 *       logs.</li>
 * </ul>
 */
@Component
public class DecisionRecorder {

    private static final Logger decisions = LoggerFactory.getLogger("ratelimit.decisions");
    private static final long LOG_INTERVAL_NANOS = TimeUnit.SECONDS.toNanos(1);

    public record Context(String requestId, String path, Policy policy, String identity, String plan) {
    }

    private static final class Sample {
        long lastLoggedNanos;
        long suppressed;
    }

    private final MeterRegistry meters;
    private final PlanCache plans;
    private final ConfigVersion configVersion;
    private final String gateway;
    private final Cache<String, Sample> samples = Caffeine.newBuilder()
            .expireAfterAccess(Duration.ofMinutes(1))
            .maximumSize(100_000)
            .build();

    public DecisionRecorder(MeterRegistry meters, PlanCache plans, ConfigVersion configVersion,
                            @Value("${server.port:8080}") int port) {
        this.meters = meters;
        this.plans = plans;
        this.configVersion = configVersion;
        this.gateway = hostName() + ":" + port;
    }

    public void decided(Context context, RateLimitDecision decision, long checkNanos) {
        String outcome = decision.allowed() ? "allowed" : "rejected";
        count(context, outcome, decision.source().name());
        Timer.builder("ratelimit.check")
                .description("Time the limit check took, Redis round trips included")
                .tag("policy", context.policy().name())
                .tag("source", decision.source().name())
                .publishPercentileHistogram()
                .register(meters)
                .record(checkNanos, TimeUnit.NANOSECONDS);

        if (!decision.allowed()) {
            log(context, "REJECT", decision.rejectReason(), decision.source().name(),
                    " limit=" + decision.limit() + " count=" + decision.count()
                            + " retryAfterMs=" + decision.retryAfterMs());
        }
    }

    /** Refused with 503: Redis could not answer and the policy is FAIL_CLOSED. */
    public void unavailable(Context context) {
        count(context, "unavailable", "NONE");
        log(context, "UNAVAILABLE", "FAIL_CLOSED", "NONE", "");
    }

    private void count(Context context, String outcome, String source) {
        Counter.builder("ratelimit.decisions")
                .description("Limit decisions")
                .tag("policy", context.policy().name())
                .tag("decision", outcome)
                .tag("source", source)
                .tag("plan", context.plan() == null ? "none" : context.plan())
                .tag("identity_type", identityType(context.identity()))
                .register(meters)
                .increment();
    }

    private void log(Context context, String decision, String reason, String source, String numbers) {
        Sample sample = samples.get(context.policy().name() + "|" + context.identity(), key -> new Sample());
        long suppressed;
        synchronized (sample) {
            long now = System.nanoTime();
            if (sample.lastLoggedNanos != 0 && now - sample.lastLoggedNanos < LOG_INTERVAL_NANOS) {
                sample.suppressed++;
                return;
            }
            suppressed = sample.suppressed;
            sample.suppressed = 0;
            sample.lastLoggedNanos = now;
        }

        Policy policy = context.policy();
        String line = "decision=" + decision + " reason=" + reason + " source=" + source
                + " policy=" + policy.name() + " algorithm=" + policy.algorithm()
                + " identity=" + context.identity()
                + " key=" + RedisRateLimiter.key(context.identity(), policy)
                + numbers + " window=" + policy.window()
                + " plan=" + (context.plan() == null ? "-" : context.plan()) + planVersion(context)
                + " configVersion=" + configVersion.value() + " gateway=" + gateway
                + " path=" + context.path() + " requestId=" + context.requestId()
                + " suppressedSinceLast=" + suppressed;
        if ("UNAVAILABLE".equals(decision)) {
            decisions.warn(line);
        } else {
            decisions.info(line);
        }
    }

    private String planVersion(Context context) {
        if (context.plan() == null || !context.identity().startsWith("user:")) {
            return "";
        }
        PlanChanged cached = plans.peek(Long.parseLong(context.identity().substring("user:".length())));
        return " planVersion=" + (cached == null ? "?" : cached.version());
    }

    static String identityType(String identity) {
        int colon = identity.indexOf(':');
        return colon < 0 ? identity : identity.substring(0, colon);
    }

    public String gateway() {
        return gateway;
    }

    private static String hostName() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (UnknownHostException e) {
            return "unknown";
        }
    }
}
