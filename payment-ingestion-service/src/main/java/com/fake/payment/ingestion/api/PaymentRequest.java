package com.fake.payment.ingestion.api;

import com.fake.payment.ingestion.validation.SupportedCurrency;
import com.fake.payment.ingestion.validation.ValidIpAddress;
import jakarta.validation.constraints.DecimalMin;
import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import java.math.BigDecimal;

/**
 * Inbound payment payload.
 *
 * <p>Everything here is validated before the payment reaches Kafka. Downstream this is a
 * streaming job with no way to ask the caller for a correction: a null {@code accountId}
 * becomes a null partition key (destroying per-account ordering, which the velocity rule
 * depends on), and a bogus {@code timestamp} moves the job's watermark, which can drop
 * unrelated in-flight payments as late data.
 */
public record PaymentRequest(

        /** Optional caller-supplied idempotency key; generated when absent. */
        @Size(max = 64, message = "must be at most 64 characters")
        @Pattern(regexp = "^[A-Za-z0-9_.:-]*$", message = "must be alphanumeric with _ . : - only")
        String transactionId,

        @NotBlank(message = "is required")
        @Size(max = 64, message = "must be at most 64 characters")
        @Pattern(regexp = "^[A-Za-z0-9_.:-]+$", message = "must be alphanumeric with _ . : - only")
        String accountId,

        @NotNull(message = "is required")
        @DecimalMin(value = "0.01", message = "must be at least 0.01")
        @Digits(integer = 15, fraction = 2, message = "must have at most 15 integer and 2 fraction digits")
        BigDecimal amount,

        @NotBlank(message = "is required")
        @SupportedCurrency
        String currency,

        @ValidIpAddress
        String ipAddress,

        /** Event time in epoch millis. Defaults to server receipt time when omitted. */
        Long timestamp
) {
}
