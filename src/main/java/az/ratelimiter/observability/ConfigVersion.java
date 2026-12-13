package az.ratelimiter.observability;

import az.ratelimiter.config.RateLimitProperties;
import az.ratelimiter.plan.PlanProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import tools.jackson.databind.MapperFeature;
import tools.jackson.databind.SerializationFeature;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * A short hash of the limiting configuration this instance runs with. Every gateway reports it (metric, decision
 * logs, inspect); two gateways with different values limit differently. "429 only on one gateway" (Q12) is often
 * exactly that: a gateway deployed with another config, or not restarted after a change.
 *
 * <p>Only what decides limits goes in: the policies, the deadline, the plan settings. Not what differs between
 * gateways by design: the region, the coordinator's address, the random consumer group.
 */
@Component
public class ConfigVersion {

    private static final Logger log = LoggerFactory.getLogger(ConfigVersion.class);

    /** Sorted maps and properties: the same configuration gives the same text, whatever order it was bound in. */
    private static final JsonMapper CANONICAL = JsonMapper.builder()
            .enable(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
            .enable(MapperFeature.SORT_PROPERTIES_ALPHABETICALLY)
            .build();

    private final String value;

    public ConfigVersion(RateLimitProperties limits, PlanProperties plans) {
        this.value = of(limits, plans);
        log.info("Rate-limit configuration version {}", value);
    }

    public String value() {
        return value;
    }

    static String of(RateLimitProperties limits, PlanProperties plans) {
        Map<String, Object> relevant = new LinkedHashMap<>();
        relevant.put("policies", limits.policies());
        relevant.put("redisDeadline", limits.redisDeadline());
        relevant.put("plans", Map.of(
                "defaultPlan", plans.defaultPlan(),
                "cacheTtl", plans.cacheTtl(),
                "topic", plans.topic(),
                "publishAfterCommit", plans.publishAfterCommit(),
                "hintRefreshInterval", plans.hintRefreshInterval()));
        byte[] canonical = CANONICAL.writeValueAsString(relevant).getBytes(StandardCharsets.UTF_8);
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(canonical), 0, 6);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is required on every Java platform", e);
        }
    }
}
