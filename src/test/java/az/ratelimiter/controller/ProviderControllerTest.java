package az.ratelimiter.controller;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;

import static org.assertj.core.api.Assertions.assertThat;

class ProviderControllerTest {

    @Test
    void countsTheBusiestIntervalWhereverItStarts() {
        // Calls at 0.8 s-0.99 s and at 1.0 s-1.19 s: no calendar second holds more than 20 of them, but the second
        // from 0.8 s to 1.8 s holds all 40.
        ConcurrentLinkedQueue<Long> times = new ConcurrentLinkedQueue<>();
        for (int i = 0; i < 20; i++) {
            times.add(ms(800 + i * 10));
            times.add(ms(1000 + i * 10));
        }
        times.add(ms(2500));

        assertThat(ProviderController.maxWithin(times, ms(1000))).isEqualTo(40);
        assertThat(ProviderController.maxWithin(new ConcurrentLinkedQueue<>(List.of(ms(0), ms(1000))), ms(1000)))
                .as("an interval of 1 s holds calls up to, not including, 1 s apart")
                .isEqualTo(1);
    }

    private static long ms(long millis) {
        return millis * 1_000_000;
    }
}
