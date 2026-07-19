package com.fake.payment.ingestion.api;

/**
 * @param transactionId the id the payment is durably recorded under — generated here when the
 *                      caller did not supply one, so it must be returned for reconciliation.
 * @param status        always {@code ACCEPTED}: the payment is durably in Kafka, fraud
 *                      evaluation happens asynchronously.
 */
public record PaymentResponse(String transactionId, String status) {

    public static PaymentResponse accepted(String transactionId) {
        return new PaymentResponse(transactionId, "ACCEPTED");
    }
}
