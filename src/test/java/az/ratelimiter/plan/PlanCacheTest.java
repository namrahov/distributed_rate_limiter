package az.ratelimiter.plan;

import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class PlanCacheTest {

    private final FakeSubscriptions db = new FakeSubscriptions();
    private final PlanCache cache = new PlanCache(db,
            new PlanProperties("FREE", Duration.ofMinutes(5), "plan-changed", "test"));

    @Test
    void userWithoutARowHasTheDefaultPlan() {
        assertThat(cache.planOf(1)).isEqualTo("FREE");
        assertThat(cache.peek(1).version()).isZero();
    }

    @Test
    void eventsMoveThePlanForwardButNeverBack() {
        cache.apply(new PlanChanged(1, "PRO", 2));
        cache.apply(new PlanChanged(1, "FREE", 1));
        assertThat(cache.planOf(1)).isEqualTo("PRO");

        cache.apply(new PlanChanged(1, "FREE", 3));
        assertThat(cache.planOf(1)).isEqualTo("FREE");
    }

    @Test
    void slowDatabaseReadCannotOverwriteANewerEvent() throws Exception {
        // t1: a request misses and reads the database: FREE v1, but the answer is slow ...
        db.row = new PlanChanged(1, "FREE", 1);
        db.holdReads = new CountDownLatch(1);
        CompletableFuture<String> request = CompletableFuture.supplyAsync(() -> cache.planOf(1));
        assertThat(db.readStarted.await(5, TimeUnit.SECONDS)).isTrue();

        // t2: meanwhile the upgrade's event arrives.
        cache.apply(new PlanChanged(1, "PRO", 2));

        // t3: the old read returns. A plain put would now store FREE until the TTL ran out.
        db.holdReads.countDown();
        assertThat(request.get(5, TimeUnit.SECONDS)).isEqualTo("PRO");
        assertThat(cache.peek(1)).isEqualTo(new PlanChanged(1, "PRO", 2));
    }

    @Test
    void unreadableDatabaseMeansTheDefaultPlanAndNothingCached() {
        db.failing = true;
        assertThat(cache.planOf(1)).isEqualTo("FREE");
        assertThat(cache.peek(1)).isNull();
    }

    @Test
    void versionHintAheadOfTheCacheReadsTheDatabaseAtOnce() {
        // The gateway has FREE v1; the upgrade to PRO v2 is committed but its event has not arrived yet.
        cache.apply(new PlanChanged(1, "FREE", 1));
        db.row = new PlanChanged(1, "PRO", 2);

        assertThat(cache.planOf(1)).as("without a hint: the cached plan").isEqualTo("FREE");
        assertThat(cache.planOf(1, 2L)).as("hint v2: read now").isEqualTo("PRO");
        assertThat(db.reads.get()).isEqualTo(1);

        assertThat(cache.planOf(1, 2L)).as("hint satisfied: no more reads").isEqualTo("PRO");
        assertThat(db.reads.get()).isEqualTo(1);
    }

    @Test
    void madeUpVersionHintCostsOneReadPerIntervalNotOnePerRequest() {
        cache.apply(new PlanChanged(1, "FREE", 1));
        db.row = new PlanChanged(1, "FREE", 1);

        for (int i = 0; i < 100; i++) {
            assertThat(cache.planOf(1, 999L)).isEqualTo("FREE");
        }
        assertThat(db.reads.get()).isEqualTo(1);
        assertThat(cache.hintReads()).isEqualTo(1);
    }

    private static final class FakeSubscriptions extends SubscriptionService {
        volatile PlanChanged row;
        volatile CountDownLatch holdReads;
        final CountDownLatch readStarted = new CountDownLatch(1);
        final AtomicInteger reads = new AtomicInteger();
        volatile boolean failing;

        FakeSubscriptions() {
            super(null, null, null, null);
        }

        @Override
        public Optional<PlanChanged> currentPlan(long userId) {
            if (failing) {
                throw new DataAccessResourceFailureException("database down");
            }
            reads.incrementAndGet();
            readStarted.countDown();
            if (holdReads != null) {
                try {
                    holdReads.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return Optional.ofNullable(row);
        }
    }
}
