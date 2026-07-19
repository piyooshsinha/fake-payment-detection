-- Fraud alert store.
--
-- Applied by the postgres image on first start of an empty data directory. Because the
-- database now has a volume, editing this file does NOT change an existing database: drop the
-- volume (docker compose down -v) or apply a migration.

CREATE TABLE fraud_alerts (
    id             BIGSERIAL PRIMARY KEY,

    -- Idempotency key. The Flink sink is at-least-once, so a recovery replays alerts that
    -- were already written; the unique constraint plus ON CONFLICT DO NOTHING turns the
    -- replay into a no-op instead of a duplicate page for an analyst.
    alert_key      TEXT        NOT NULL,

    rule_id        TEXT        NOT NULL,

    -- What the alert is about: an ACCOUNT for the amount and velocity rules, an IP for the
    -- fan-out rule, which deliberately spans accounts.
    subject_type   TEXT        NOT NULL,
    subject_id     TEXT        NOT NULL,

    -- Nullable: an IP fan-out alert belongs to no single account.
    account_id     TEXT,

    -- Nullable: windowed rules are not about one transaction. Present for per-payment rules
    -- so an analyst can get from an alert back to the payment that caused it.
    transaction_id TEXT,

    reason         TEXT        NOT NULL,

    -- Paired: the amount rule measures dollars, velocity measures transactions, fan-out
    -- measures accounts. The number is meaningless without its unit.
    trigger_value  DOUBLE PRECISION NOT NULL,
    trigger_unit   TEXT        NOT NULL,

    details        JSONB       NOT NULL DEFAULT '{}'::jsonb,

    -- When the payments happened, versus when the job noticed. These diverge on replay and
    -- on consumer lag; alerting on the gap is how lag gets caught.
    event_time     TIMESTAMPTZ NOT NULL,
    detected_at    TIMESTAMPTZ NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT fraud_alerts_alert_key_unique UNIQUE (alert_key),
    CONSTRAINT fraud_alerts_subject_type_check CHECK (subject_type IN ('ACCOUNT', 'IP'))
);

-- "What has this account done lately", the query an analyst actually runs.
CREATE INDEX fraud_alerts_account_time_idx ON fraud_alerts (account_id, event_time DESC)
    WHERE account_id IS NOT NULL;

-- Triage by rule over a time range, and the alert feed ordered by recency.
CREATE INDEX fraud_alerts_rule_time_idx ON fraud_alerts (rule_id, event_time DESC);
CREATE INDEX fraud_alerts_event_time_idx ON fraud_alerts (event_time DESC);
CREATE INDEX fraud_alerts_subject_idx ON fraud_alerts (subject_type, subject_id, event_time DESC);

COMMENT ON TABLE fraud_alerts IS 'Findings emitted by the Flink fraud detection job. Insert-only.';
COMMENT ON COLUMN fraud_alerts.alert_key IS 'Idempotency key; unique so at-least-once replays collapse.';
COMMENT ON COLUMN fraud_alerts.trigger_value IS 'Measured value that breached the rule; see trigger_unit.';
