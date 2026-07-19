package com.fake.payment.common;

import java.io.Serializable;
import java.math.BigDecimal;
import java.math.MathContext;
import java.math.RoundingMode;
import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Normalises payment amounts to a single currency (USD) so that a threshold rule means the
 * same thing regardless of what the payment was denominated in.
 *
 * <p>Rates come from an {@link ExchangeRateProvider} and are cached for
 * {@code refreshInterval}. Refresh failures are survivable: the last known-good table keeps
 * serving, because an FX outage should not stop fraud detection. Staleness is bounded though
 * — past {@code maxStaleness}, conversion throws {@link StaleExchangeRatesException} rather
 * than judging payments against rates nobody would defend.
 *
 * <p>{@link #withDefaultRates()} returns a converter over a fixed snapshot that never expires,
 * which is what the tests and the local stack use.
 */
public final class CurrencyConverter implements Serializable {

    private static final long serialVersionUID = 1L;

    public static final String BASE_CURRENCY = "USD";

    /** Units of USD per 1 unit of the keyed currency. Snapshot, not live. */
    private static final Map<String, BigDecimal> DEFAULT_RATES_TO_USD;

    static {
        Map<String, BigDecimal> rates = new LinkedHashMap<>();
        rates.put("USD", new BigDecimal("1.00"));
        rates.put("EUR", new BigDecimal("1.08"));
        rates.put("GBP", new BigDecimal("1.27"));
        rates.put("CAD", new BigDecimal("0.73"));
        rates.put("AUD", new BigDecimal("0.66"));
        rates.put("JPY", new BigDecimal("0.0067"));
        rates.put("INR", new BigDecimal("0.012"));
        DEFAULT_RATES_TO_USD = Collections.unmodifiableMap(rates);
    }

    /** Injected so refresh and staleness are testable without sleeping. */
    @FunctionalInterface
    public interface TimeSource extends Serializable {
        long currentTimeMillis();
    }

    private final ExchangeRateProvider provider;
    private final long refreshIntervalMillis;
    private final long maxStalenessMillis;
    private final TimeSource timeSource;

    /**
     * Only remote providers are sanity-checked for a base-currency rate. A table passed to
     * {@link #withRates} is the operator stating the rates outright — including deliberately
     * partial ones in tests — whereas a provider response is untrusted input.
     */
    private final boolean validateProviderResponse;

    /** Rebuilt after deserialization on each Flink task, hence transient. */
    private transient Map<String, BigDecimal> cachedRates;
    private transient long cachedAtMillis;
    private transient long lastAttemptMillis;

    private CurrencyConverter(ExchangeRateProvider provider,
                              Duration refreshInterval,
                              Duration maxStaleness,
                              TimeSource timeSource,
                              boolean validateProviderResponse) {
        if (maxStaleness.compareTo(refreshInterval) < 0) {
            throw new IllegalArgumentException(
                    "maxStaleness must be at least the refresh interval, or every refresh is already too late");
        }
        this.provider = provider;
        this.refreshIntervalMillis = refreshInterval.toMillis();
        this.maxStalenessMillis = maxStaleness.toMillis();
        this.timeSource = timeSource;
        this.validateProviderResponse = validateProviderResponse;
    }

    /** A fixed snapshot that never refreshes and never goes stale. */
    public static CurrencyConverter withDefaultRates() {
        return withRates(DEFAULT_RATES_TO_USD);
    }

    /** A fixed table supplied by the caller. Never refreshes, never goes stale. */
    public static CurrencyConverter withRates(Map<String, BigDecimal> ratesToBase) {
        Map<String, BigDecimal> snapshot = normalise(ratesToBase);
        return new CurrencyConverter(() -> snapshot, Duration.ofDays(365 * 100L),
                Duration.ofDays(365 * 100L), System::currentTimeMillis, false);
    }

    public static CurrencyConverter withProvider(ExchangeRateProvider provider,
                                                 Duration refreshInterval,
                                                 Duration maxStaleness) {
        return new CurrencyConverter(provider, refreshInterval, maxStaleness, System::currentTimeMillis, true);
    }

    /** Test seam. */
    static CurrencyConverter withProvider(ExchangeRateProvider provider,
                                          Duration refreshInterval,
                                          Duration maxStaleness,
                                          TimeSource timeSource) {
        return new CurrencyConverter(provider, refreshInterval, maxStaleness, timeSource, true);
    }

    public boolean supports(String currency) {
        if (currency == null) {
            return false;
        }
        try {
            return rates().containsKey(normaliseCode(currency));
        } catch (StaleExchangeRatesException e) {
            return false;
        }
    }

    public Set<String> supportedCurrencies() {
        return rates().keySet();
    }

    /**
     * @throws UnsupportedCurrencyException if no rate is held for {@code currency}. Callers in
     *         the streaming path must route these to the dead-letter topic rather than guess:
     *         silently treating an unknown currency as USD is how a ¥1,000,000 payment slips
     *         past a $10,000 threshold — or how a ¥10,001 payment gets flagged as fraud.
     * @throws StaleExchangeRatesException if the cached rates are past their maximum age.
     */
    public BigDecimal toBaseCurrency(BigDecimal amount, String currency) {
        if (amount == null) {
            throw new IllegalArgumentException("amount must not be null");
        }
        BigDecimal rate = rates().get(normaliseCode(currency));
        if (rate == null) {
            throw new UnsupportedCurrencyException(currency);
        }
        return amount.multiply(rate, MathContext.DECIMAL64).setScale(2, RoundingMode.HALF_UP);
    }

    /** Age of the rates currently being served. */
    public Duration rateAge() {
        return cachedRates == null
                ? Duration.ZERO
                : Duration.ofMillis(timeSource.currentTimeMillis() - cachedAtMillis);
    }

    private synchronized Map<String, BigDecimal> rates() {
        long now = timeSource.currentTimeMillis();

        boolean dueForRefresh = cachedRates == null || now - cachedAtMillis >= refreshIntervalMillis;
        // Do not hammer a failing provider on every payment: one attempt per refresh interval.
        boolean attemptedRecently = cachedRates != null && now - lastAttemptMillis < refreshIntervalMillis;

        if (dueForRefresh && !attemptedRecently) {
            lastAttemptMillis = now;
            try {
                Map<String, BigDecimal> fetched = normalise(provider.ratesToBase());
                if (validateProviderResponse) {
                    if (fetched.isEmpty()) {
                        throw new IllegalStateException("provider returned an empty rate table");
                    }
                    if (!fetched.containsKey(BASE_CURRENCY)) {
                        throw new IllegalStateException("provider returned no rate for " + BASE_CURRENCY);
                    }
                }
                cachedRates = fetched;
                cachedAtMillis = now;
            } catch (RuntimeException e) {
                if (cachedRates == null) {
                    // Nothing to fall back to — starting up blind is not survivable.
                    throw e;
                }
                // Otherwise keep serving the previous table; staleness is checked below.
            }
        }

        long age = now - cachedAtMillis;
        if (age > maxStalenessMillis) {
            throw new StaleExchangeRatesException(Duration.ofMillis(age), Duration.ofMillis(maxStalenessMillis));
        }
        return cachedRates;
    }

    private static Map<String, BigDecimal> normalise(Map<String, BigDecimal> rates) {
        Map<String, BigDecimal> normalised = new LinkedHashMap<>();
        rates.forEach((code, rate) -> normalised.put(normaliseCode(code), rate));
        return Collections.unmodifiableMap(normalised);
    }

    private static String normaliseCode(String currency) {
        return currency == null ? null : currency.trim().toUpperCase(Locale.ROOT);
    }
}
