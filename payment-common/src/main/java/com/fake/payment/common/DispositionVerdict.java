package com.fake.payment.common;

/**
 * An analyst's verdict on an alert.
 *
 * <p>Only {@link #CONFIRMED_FRAUD} and {@link #LEGITIMATE} are labels a supervised model can
 * learn from. {@link #UNKNOWN} exists so an analyst can record "looked, couldn't tell" without
 * poisoning the training set — those rows are stored but excluded from the training join.
 */
public enum DispositionVerdict {
    CONFIRMED_FRAUD,
    LEGITIMATE,
    UNKNOWN
}
