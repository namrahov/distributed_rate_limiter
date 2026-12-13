package az.ratelimiter.limiter;

import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class RequestIdsTest {

    @Test
    void idsAreUniqueAndShort() {
        RequestIds ids = new RequestIds();
        Set<String> seen = new HashSet<>();
        for (int i = 0; i < 100_000; i++) {
            assertThat(seen.add(ids.next())).isTrue();
        }
        // 6 instance chars + "." + 3 base62 digits after 100 000 ids, against 36 for a UUID.
        assertThat(ids.next()).hasSize(10);
    }

    @Test
    void instancesDifferSoTheirIdsDoNotCollide() {
        assertThat(new RequestIds().next()).isNotEqualTo(new RequestIds().next());
    }

    @Test
    void base62() {
        assertThat(RequestIds.base62(0)).isEqualTo("0");
        assertThat(RequestIds.base62(61)).isEqualTo("z");
        assertThat(RequestIds.base62(62)).isEqualTo("10");
        assertThat(RequestIds.base62(Long.MAX_VALUE)).hasSize(11);
    }
}
