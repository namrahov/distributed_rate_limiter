package az.ratelimiter.gateway;

import az.ratelimiter.config.RateLimitProperties;
import az.ratelimiter.config.RateLimitProperties.Policy;
import az.ratelimiter.limiter.Algorithm;
import az.ratelimiter.limiter.KeyBy;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;

import java.time.Duration;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class RequestMatchingTest {

    private final PolicyMatcher matcher = new PolicyMatcher(new RateLimitProperties(List.of(
            new Policy("search", "/api/search", Algorithm.FIXED_WINDOW, 100, Duration.ofMinutes(1), null, null, null, null)),
            null));

    private final ClientIdentityResolver resolver = new ClientIdentityResolver();

    @Test
    void encodedOrMatrixVariantsOfAPathAreLimitedLikeThePathItself() {
        assertThat(matcher.match(get("/api/search"))).isPresent();
        assertThat(matcher.match(get("/api/%73earch"))).isPresent();
        assertThat(matcher.match(get("/api/search;x=1"))).isPresent();
        assertThat(matcher.match(get("/api/login"))).isEmpty();
    }

    @Test
    void authenticatedCallerIsLimitedByUserIdAnonymousByIp() {
        MockHttpServletRequest user = get("/api/search");
        user.addHeader(ClientIdentityResolver.USER_ID_HEADER, "123");
        assertThat(resolver.resolve(user)).isEqualTo("user:123");

        MockHttpServletRequest anonymous = get("/api/search");
        anonymous.setRemoteAddr("10.0.0.7");
        anonymous.addHeader("X-Forwarded-For", "1.2.3.4");
        assertThat(resolver.resolve(anonymous)).isEqualTo("ip:10.0.0.7");
    }

    @Test
    void apiClientIsLimitedByAHashOfItsKeyNeverTheKeyItself() {
        String apiKey = "partner-secret-0123456789";
        MockHttpServletRequest request = get("/api/partner/data");
        request.setRemoteAddr("10.0.0.7");
        request.addHeader(ClientIdentityResolver.API_KEY_HEADER, apiKey);

        String identity = resolver.resolve(request);
        assertThat(identity).matches("api_key:[0-9a-f]{16}").doesNotContain(apiKey);
        assertThat(identity).isEqualTo("api_key:" + ClientIdentityResolver.apiKeyId(apiKey));

        MockHttpServletRequest fromAnotherMachine = get("/api/partner/data");
        fromAnotherMachine.setRemoteAddr("10.0.0.8");
        fromAnotherMachine.addHeader(ClientIdentityResolver.API_KEY_HEADER, apiKey);
        assertThat(resolver.resolve(fromAnotherMachine)).isEqualTo(identity);
    }

    @Test
    void globalPolicyCountsEveryCallerInOneKey() {
        Policy provider = new Policy("provider-log", "/api/provider/charge/log", Algorithm.SLIDING_WINDOW_LOG, 950,
                Duration.ofSeconds(1), null, null, null, null, null, null, KeyBy.GLOBAL);
        MockHttpServletRequest alice = get("/api/provider/charge/log");
        alice.addHeader(ClientIdentityResolver.USER_ID_HEADER, "1");
        MockHttpServletRequest bob = get("/api/provider/charge/log");
        bob.addHeader(ClientIdentityResolver.USER_ID_HEADER, "2");

        assertThat(resolver.resolve(alice, provider)).isEqualTo("global");
        assertThat(resolver.resolve(bob, provider)).isEqualTo("global");
    }

    @Test
    void malformedUserIdCannotInjectIntoTheRedisKey() {
        MockHttpServletRequest request = get("/api/search");
        request.setRemoteAddr("10.0.0.7");
        request.addHeader(ClientIdentityResolver.USER_ID_HEADER, "1:login:sliding_log");
        assertThat(resolver.resolve(request)).isEqualTo("ip:10.0.0.7");
    }

    private static MockHttpServletRequest get(String uri) {
        return new MockHttpServletRequest("GET", uri);
    }
}
