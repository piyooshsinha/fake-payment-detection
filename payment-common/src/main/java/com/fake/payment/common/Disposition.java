package com.fake.payment.common;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * An analyst's verdict on one alert, as it travels over Kafka from the ingestion service to the
 * processor.
 *
 * <p>Keyed downstream by {@link #alertKey}, which ties it back to the exact alert (and through
 * the alert's stored features, to a labeled training example). {@link #analyst} is the
 * authenticated client that submitted the verdict — attribution matters here even more than on
 * payments, because a label is only as trustworthy as who assigned it.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class Disposition implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Idempotency and join key: the alert_key of the alert being judged. */
    private String alertKey;

    /** The payment the alert was about, when the alert carried one. Advisory; the join is on alertKey. */
    private String transactionId;

    private DispositionVerdict verdict;

    /** Free-text justification, kept for audit; never used as a model feature. */
    private String reason;

    /** Authenticated client id that submitted the verdict. */
    private String analyst;

    /** When the analyst decided, epoch millis. */
    private long decidedAtMillis;
}
