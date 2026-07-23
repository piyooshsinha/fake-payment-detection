package com.fake.payment.ingestion.api;

/**
 * @param alertKey the alert the verdict was recorded against.
 * @param status   always {@code RECORDED}: the verdict is durably on the topic; the processor
 *                 writes it to the dispositions table asynchronously.
 */
public record DispositionResponse(String alertKey, String status) {

    public static DispositionResponse recorded(String alertKey) {
        return new DispositionResponse(alertKey, "RECORDED");
    }
}
