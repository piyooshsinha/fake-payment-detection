package com.fake.payment.common;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CurrencyConverterTest {

    private final CurrencyConverter converter = CurrencyConverter.withDefaultRates();

    @Test
    void usdIsUnchanged() {
        assertEquals(new BigDecimal("25000.00"), converter.toBaseCurrency(new BigDecimal("25000"), "USD"));
    }

    @Test
    void yenAmountThatLooksLargeIsSmallInUsd() {
        // The bug this class exists to prevent: ¥10,001 must not clear a $10,000 threshold.
        BigDecimal usd = converter.toBaseCurrency(new BigDecimal("10001"), "JPY");
        assertTrue(usd.compareTo(new BigDecimal("10000")) < 0, "expected " + usd + " < 10000");
    }

    @Test
    void yenAmountThatIsGenuinelyLargeConverts() {
        BigDecimal usd = converter.toBaseCurrency(new BigDecimal("3000000"), "JPY");
        assertTrue(usd.compareTo(new BigDecimal("10000")) > 0, "expected " + usd + " > 10000");
    }

    @Test
    void currencyCodeIsCaseAndWhitespaceInsensitive() {
        assertEquals(converter.toBaseCurrency(BigDecimal.TEN, "EUR"),
                converter.toBaseCurrency(BigDecimal.TEN, " eur "));
    }

    @Test
    void resultIsScaledToCents() {
        assertEquals(2, converter.toBaseCurrency(new BigDecimal("123.456789"), "USD").scale());
    }

    @Test
    void unknownCurrencyThrowsRatherThanAssumingUsd() {
        UnsupportedCurrencyException e = assertThrows(UnsupportedCurrencyException.class,
                () -> converter.toBaseCurrency(BigDecimal.TEN, "XYZ"));
        assertEquals("XYZ", e.getCurrency());
    }

    @Test
    void nullCurrencyThrows() {
        assertThrows(UnsupportedCurrencyException.class, () -> converter.toBaseCurrency(BigDecimal.TEN, null));
        assertFalse(converter.supports(null));
    }

    @Test
    void supportsReportsTheConfiguredSet() {
        assertTrue(converter.supports("gbp"));
        assertFalse(converter.supports("XYZ"));
        assertTrue(converter.supportedCurrencies().contains("USD"));
    }

    @Test
    void customRatesOverrideDefaults() {
        CurrencyConverter custom = CurrencyConverter.withRates(Map.of("XYZ", new BigDecimal("2.00")));
        assertEquals(new BigDecimal("20.00"), custom.toBaseCurrency(BigDecimal.TEN, "xyz"));
        assertFalse(custom.supports("USD"), "custom rate table should not inherit defaults");
    }
}
