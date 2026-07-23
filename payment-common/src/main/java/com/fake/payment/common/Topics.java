package com.fake.payment.common;

/** Kafka topic names shared between producer and consumer. */
public final class Topics {

    public static final String PAYMENTS = "payments";

    /** Records the processor could not parse or could not evaluate. */
    public static final String PAYMENTS_DLQ = "payments.dlq";

    /**
     * Alerts, published alongside the database write so downstream consumers (paging, case
     * management, an analyst UI) get told rather than having to poll Postgres.
     */
    public static final String FRAUD_ALERTS = "fraud-alerts";

    /**
     * Analyst verdicts on alerts. This is the label stream: an analyst marks an alert as
     * confirmed fraud or a false positive, the verdict lands here, the processor writes it to
     * the dispositions table, and the alert's stored feature vector plus the verdict become one
     * labeled training example. Without this loop there is nothing to train a supervised model
     * on.
     */
    public static final String ALERT_DISPOSITIONS = "alert-dispositions";

    private Topics() {
    }
}
