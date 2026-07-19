package com.fake.payment.common;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CurrencyConverterRefreshTest {

    private static final Duration REFRESH = Duration.ofMinutes(5);
    private static final Duration MAX_STALENESS = Duration.ofHours(1);

    /** Hand-wound so refresh and staleness are exercised without sleeping. */
    private static final class MutableTime implements CurrencyConverter.TimeSource {
        private long now = 1_000_000L;

        void advance(Duration duration) {
            now += duration.toMillis();
        }

        @Override
        public long currentTimeMillis() {
            return now;
        }
    }

    private final MutableTime time = new MutableTime();

    private static Map<String, BigDecimal> table(String eurRate) {
        return Map.of("USD", new BigDecimal("1.00"), "EUR", new BigDecimal(eurRate));
    }

    @Test
    void servesRatesFromTheProvider() {
        CurrencyConverter converter = CurrencyConverter.withProvider(
                () -> table("1.10"), REFRESH, MAX_STALENESS, time);
        assertEquals(new BigDecimal("11.00"), converter.toBaseCurrency(BigDecimal.TEN, "EUR"));
    }

    @Test
    void picksUpNewRatesAfterTheRefreshInterval() {
        AtomicReference<String> rate = new AtomicReference<>("1.10");
        CurrencyConverter converter = CurrencyConverter.withProvider(
                () -> table(rate.get()), REFRESH, MAX_STALENESS, time);

        assertEquals(new BigDecimal("11.00"), converter.toBaseCurrency(BigDecimal.TEN, "EUR"));

        rate.set("1.20");
        assertEquals(new BigDecimal("11.00"), converter.toBaseCurrency(BigDecimal.TEN, "EUR"),
                "rates should be cached until the interval elapses");

        time.advance(REFRESH);
        assertEquals(new BigDecimal("12.00"), converter.toBaseCurrency(BigDecimal.TEN, "EUR"));
    }

    @Test
    void keepsServingTheLastGoodRatesWhenTheProviderFails() {
        AtomicReference<Boolean> broken = new AtomicReference<>(false);
        CurrencyConverter converter = CurrencyConverter.withProvider(() -> {
            if (broken.get()) {
                throw new IllegalStateException("FX service unavailable");
            }
            return table("1.10");
        }, REFRESH, MAX_STALENESS, time);

        converter.toBaseCurrency(BigDecimal.TEN, "EUR");
        broken.set(true);
        time.advance(REFRESH);

        // An FX outage must not stop fraud detection.
        assertEquals(new BigDecimal("11.00"), converter.toBaseCurrency(BigDecimal.TEN, "EUR"));
    }

    @Test
    void doesNotRetryAFailingProviderOnEveryPayment() {
        AtomicInteger calls = new AtomicInteger();
        CurrencyConverter converter = CurrencyConverter.withProvider(() -> {
            if (calls.getAndIncrement() > 0) {
                throw new IllegalStateException("FX service unavailable");
            }
            return table("1.10");
        }, REFRESH, MAX_STALENESS, time);

        converter.toBaseCurrency(BigDecimal.TEN, "EUR");
        time.advance(REFRESH);
        for (int i = 0; i < 50; i++) {
            converter.toBaseCurrency(BigDecimal.TEN, "EUR");
        }
        assertEquals(2, calls.get(), "one attempt per refresh interval, not one per payment");
    }

    @Test
    void refusesToConvertOnceRatesArePastTheirMaximumAge() {
        AtomicReference<Boolean> broken = new AtomicReference<>(false);
        CurrencyConverter converter = CurrencyConverter.withProvider(() -> {
            if (broken.get()) {
                throw new IllegalStateException("FX service unavailable");
            }
            return table("1.10");
        }, REFRESH, MAX_STALENESS, time);

        converter.toBaseCurrency(BigDecimal.TEN, "EUR");
        broken.set(true);
        time.advance(MAX_STALENESS.plusMinutes(1));

        // Tolerating an outage is one thing; judging payments against hour-old rates is
        // another. These go to the dead-letter topic where someone can see them.
        assertThrows(StaleExchangeRatesException.class,
                () -> converter.toBaseCurrency(BigDecimal.TEN, "EUR"));
    }

    @Test
    void failsFastWhenTheVeryFirstFetchFails() {
        CurrencyConverter converter = CurrencyConverter.withProvider(() -> {
            throw new IllegalStateException("FX service unavailable");
        }, REFRESH, MAX_STALENESS, time);

        // Nothing to fall back on: starting up blind would silently mis-judge every payment.
        RuntimeException e = assertThrows(RuntimeException.class,
                () -> converter.toBaseCurrency(BigDecimal.TEN, "EUR"));
        assertTrue(e.getMessage().contains("FX service"), e.getMessage());
    }

    @Test
    void ignoresAProviderResponseMissingTheBaseCurrency() {
        AtomicReference<Map<String, BigDecimal>> response = new AtomicReference<>(table("1.10"));
        CurrencyConverter converter = CurrencyConverter.withProvider(
                response::get, REFRESH, MAX_STALENESS, time);

        converter.toBaseCurrency(BigDecimal.TEN, "EUR");
        response.set(Map.of("EUR", new BigDecimal("99.00"))); // no USD — a broken response
        time.advance(REFRESH);

        assertEquals(new BigDecimal("11.00"), converter.toBaseCurrency(BigDecimal.TEN, "EUR"),
                "a malformed rate table must not replace a good one");
    }

    @Test
    void rejectsAMaxStalenessShorterThanTheRefreshInterval() {
        // Otherwise every table is stale the moment it is fetched.
        assertThrows(IllegalArgumentException.class, () -> CurrencyConverter.withProvider(
                () -> table("1.10"), Duration.ofHours(1), Duration.ofMinutes(5)));
    }
}
