package com.fake.payment.common;

/** Thrown when a payment carries a currency we hold no conversion rate for. */
public class UnsupportedCurrencyException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    private final String currency;

    public UnsupportedCurrencyException(String currency) {
        super("Unsupported currency: " + currency);
        this.currency = currency;
    }

    public String getCurrency() {
        return currency;
    }
}
