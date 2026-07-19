package com.fake.payment.common;

import java.io.Serializable;
import java.math.BigDecimal;
import java.util.Map;

/**
 * Source of exchange rates, expressed as units of the base currency per 1 unit of the keyed
 * currency.
 *
 * <p>Implementations are held by Flink operators, so they must be {@link Serializable} and
 * must not hold open connections across serialization — open resources lazily on first use.
 *
 * <p>Implementations may throw from {@link #ratesToBase()}; callers keep serving the last
 * known-good rates rather than failing detection outright.
 */
@FunctionalInterface
public interface ExchangeRateProvider extends Serializable {

    /**
     * @return a complete rate table. Must include {@link CurrencyConverter#BASE_CURRENCY}.
     * @throws RuntimeException if rates could not be fetched.
     */
    Map<String, BigDecimal> ratesToBase();
}
