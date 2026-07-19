package com.fake.payment.common;

import java.time.Duration;

/**
 * Thrown when the cached rates are too old to judge a payment against.
 *
 * <p>Deliberately not silent. Once rates are stale enough, a threshold comparison stops being
 * meaningful, and quietly converting at last month's rate is worse than declining to decide:
 * the payment goes to the dead-letter topic where someone can see it, rather than being
 * cleared or flagged on a number nobody can defend.
 */
public class StaleExchangeRatesException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public StaleExchangeRatesException(Duration age, Duration maxAge) {
        super("Exchange rates are " + age.toSeconds() + "s old, which exceeds the maximum of "
                + maxAge.toSeconds() + "s");
    }
}
