package com.fake.payment.ingestion.api;

import com.fake.payment.common.DispositionVerdict;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

/**
 * An analyst's verdict on one alert, submitted through the API.
 *
 * <p>This is how a label enters the system. It is validated as strictly as a payment because a
 * bad label is worse than a missing one — a mislabeled example trains the model to be wrong on
 * purpose — so the alert key is checked for shape and the verdict must be a recognised value.
 */
public record DispositionRequest(

        @NotBlank(message = "is required")
        @Size(max = 200, message = "must be at most 200 characters")
        @Pattern(regexp = "^[A-Za-z0-9_.:-]+$", message = "must be alphanumeric with _ . : - only")
        String alertKey,

        @Size(max = 64, message = "must be at most 64 characters")
        @Pattern(regexp = "^[A-Za-z0-9_.:-]*$", message = "must be alphanumeric with _ . : - only")
        String transactionId,

        @NotNull(message = "is required (CONFIRMED_FRAUD, LEGITIMATE, or UNKNOWN)")
        DispositionVerdict verdict,

        @Size(max = 1000, message = "must be at most 1000 characters")
        String reason
) {
}
