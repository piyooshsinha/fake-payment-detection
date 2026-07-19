package com.fake.payment.ingestion.service;

/** The payment could not be durably recorded; the caller must retry. */
public class PaymentPublishException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    public PaymentPublishException(String message, Throwable cause) {
        super(message, cause);
    }
}
