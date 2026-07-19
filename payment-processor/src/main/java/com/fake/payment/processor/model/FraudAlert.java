package com.fake.payment.processor.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;

/**
 * A fraud finding, ready to be written to {@code fraud_alerts}.
 *
 * <p>{@link #alertKey} is the idempotency key. The sink is at-least-once, so the same alert
 * can be produced again after a restart; the key carries a unique constraint in Postgres and
 * the insert is {@code ON CONFLICT DO NOTHING}, which turns a replay into a no-op instead of
 * a duplicate page for an on-call analyst.
 *
 * <p>{@link #triggerValue} is paired with {@link #triggerUnit} because rules measure different
 * things — dollars for the amount rule, transaction counts for velocity, distinct accounts for
 * IP fan-out. A single unlabelled numeric column cannot be read without knowing which rule
 * produced the row.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class FraudAlert implements Serializable {

    private static final long serialVersionUID = 1L;

    private String alertKey;
    private String ruleId;

    /** {@code ACCOUNT} or {@code IP} — what the alert is about. */
    private String subjectType;
    private String subjectId;

    /** Populated for account-scoped rules; null for IP fan-out, which spans accounts. */
    private String accountId;

    /** Populated for per-transaction rules; null for windowed rules. */
    private String transactionId;

    private String reason;
    private double triggerValue;
    private String triggerUnit;

    /** Rule-specific context as a JSON object; stored as jsonb. */
    private String detailsJson;

    /** Event time of the payment (or window end) the alert is derived from. */
    private long eventTimeMillis;

    /** Wall-clock time the alert was produced; differs from event time on replay. */
    private long detectedAtMillis;

    /**
     * How long after this alert the same rule should stay quiet about the same subject.
     *
     * <p>Carried per alert because the right interval is a property of the rule, not of the
     * pipeline: a windowed rule must suppress for at least its own window length or every
     * overlapping window reports the same incident again, while a per-transaction rule wants
     * no suppression at all — two large payments are two findings.
     */
    private long suppressionMillis;

    /**
     * Suppression key: repeat findings about the same subject from the same rule collapse into
     * one alert. Distinct from {@link #alertKey}, which identifies a single emitted alert.
     */
    public String suppressionKey() {
        return ruleId + "|" + subjectId;
    }
}
