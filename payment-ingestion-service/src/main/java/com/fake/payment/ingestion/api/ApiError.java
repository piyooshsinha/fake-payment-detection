package com.fake.payment.ingestion.api;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.time.Instant;
import java.util.Map;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record ApiError(String code, String message, Map<String, String> fieldErrors, Instant timestamp) {

    public static ApiError of(String code, String message) {
        return new ApiError(code, message, null, Instant.now());
    }

    public static ApiError validation(Map<String, String> fieldErrors) {
        return new ApiError("VALIDATION_FAILED", "Request validation failed", fieldErrors, Instant.now());
    }
}
