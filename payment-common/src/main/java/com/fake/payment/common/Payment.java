package com.fake.payment.common;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.math.BigDecimal;

/**
 * The payment event as it travels over Kafka.
 *
 * <p>Shared by the ingestion service (producer) and the Flink processor (consumer) so the
 * wire format cannot drift between them. Kept as a mutable POJO with a no-arg constructor
 * and public accessors because Flink's POJO serializer requires exactly that; deviating
 * silently falls back to Kryo, which is slower and blocks state schema evolution.
 *
 * <p>{@code amount} is a {@link BigDecimal}: binary floating point cannot represent decimal
 * currency amounts exactly, and a fraud threshold compared against an accumulated double is
 * a threshold you cannot reason about.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class Payment implements Serializable {

    private static final long serialVersionUID = 1L;

    private String transactionId;
    private String accountId;
    private BigDecimal amount;
    private String currency;
    private String ipAddress;

    /** Event time, epoch millis. Stamped by the ingestion service if the caller omits it. */
    private long timestamp;

    /**
     * Which authenticated API client submitted this payment. Null when authentication is
     * disabled. Carried through to alerts so a fraudulent payment can be traced back to the
     * system that sent it — the first question asked about any alert.
     */
    private String sourceClientId;
}
