package com.fake.payment.ingestion.service;

/** The payment is well-formed JSON but not acceptable; the caller must fix it, not retry. */
public class InvalidPaymentException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    private final String field;

    public InvalidPaymentException(String field, String message) {
        super(message);
        this.field = field;
    }

    public String getField() {
        return field;
    }
}
