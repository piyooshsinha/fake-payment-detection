package com.fake.payment.ingestion.web;

import com.fake.payment.ingestion.api.ApiError;
import com.fake.payment.ingestion.service.InvalidPaymentException;
import com.fake.payment.ingestion.service.PaymentPublishException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.LinkedHashMap;
import java.util.Map;

@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ApiError> handleValidation(MethodArgumentNotValidException e) {
        Map<String, String> fieldErrors = new LinkedHashMap<>();
        e.getBindingResult().getFieldErrors()
                .forEach(fe -> fieldErrors.putIfAbsent(fe.getField(), fe.getDefaultMessage()));
        return ResponseEntity.badRequest().body(ApiError.validation(fieldErrors));
    }

    @ExceptionHandler(InvalidPaymentException.class)
    public ResponseEntity<ApiError> handleInvalidPayment(InvalidPaymentException e) {
        return ResponseEntity.badRequest()
                .body(ApiError.validation(Map.of(e.getField(), e.getMessage())));
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<ApiError> handleUnreadable(HttpMessageNotReadableException e) {
        // Body shape is the caller's problem, but never echo the parser message back: it can
        // contain fragments of the payload we were just asked to treat as sensitive.
        log.debug("Rejected unreadable request body", e);
        return ResponseEntity.badRequest()
                .body(ApiError.of("MALFORMED_REQUEST", "Request body is not valid JSON for a payment"));
    }

    /**
     * The payment was not durably recorded. 503 with {@code Retry-After} so callers retry
     * rather than assume the payment landed — retries are safe because the caller can supply
     * a stable {@code transactionId}.
     */
    @ExceptionHandler(PaymentPublishException.class)
    public ResponseEntity<ApiError> handlePublishFailure(PaymentPublishException e) {
        log.error("Payment publish failed", e);
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .header(HttpHeaders.RETRY_AFTER, "5")
                .body(ApiError.of("PAYMENT_NOT_RECORDED",
                        "The payment could not be recorded and was not accepted. Retry with the same transactionId."));
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ApiError> handleUnexpected(Exception e) {
        log.error("Unhandled exception", e);
        return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(ApiError.of("INTERNAL_ERROR", "Unexpected error"));
    }
}
