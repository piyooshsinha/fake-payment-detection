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

    private Topics() {
    }
}
