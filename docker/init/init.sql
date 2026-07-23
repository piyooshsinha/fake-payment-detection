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


-- ============================================================================
-- Analyst verdicts (the label store).
--
-- One row per alert an analyst has judged. This is the other half of the ML loop: an ML alert
-- records its feature vector in fraud_alerts.details, an analyst records here whether it was
-- real, and the training_examples view below marries the two into a labeled example. Without
-- this table there are no labels, and with no labels there is no supervised model — only the
-- unsupervised scorer.
-- ============================================================================

CREATE TABLE dispositions (
    -- One verdict per alert. The processor upserts on this key, so a revised verdict overwrites
    -- rather than accumulating contradictory labels for the same alert.
    alert_key      TEXT        PRIMARY KEY,

    -- Advisory copy of the payment the alert was about; the join to alerts is on alert_key.
    transaction_id TEXT,

    verdict        TEXT        NOT NULL,

    -- Who decided. A label is only as trustworthy as its source, so this is never null in
    -- practice (the ingestion service stamps the authenticated analyst).
    analyst        TEXT,

    reason         TEXT,

    -- When the analyst decided. The upsert only advances this forward, so a replayed older
    -- verdict cannot overwrite a newer one.
    decided_at     TIMESTAMPTZ NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT dispositions_verdict_check
        CHECK (verdict IN ('CONFIRMED_FRAUD', 'LEGITIMATE', 'UNKNOWN'))
);

CREATE INDEX dispositions_verdict_idx ON dispositions (verdict, decided_at DESC);

COMMENT ON TABLE dispositions IS 'Analyst verdicts on alerts. The label store for supervised training.';


-- ============================================================================
-- Training examples (the join a data scientist trains on).
--
-- Labeled feature rows, one per ML alert that has been dispositioned as fraud or legitimate.
-- The features are read straight back out of the alert's stored JSON, so what the model trains
-- on is byte-for-byte what the live scorer emitted — there is no second feature definition to
-- drift out of sync.
--
-- Sampling caveat, stated honestly: only payments the ML scorer already alerted on appear here,
-- because only those got a verdict. The model therefore learns to rank within the scorer's own
-- alerts, not across all traffic. That is the standard bootstrap for a fraud model with no
-- prior labels; broadening it later means occasionally dispositioning a sample of un-alerted
-- payments too.
-- ============================================================================

CREATE VIEW training_examples AS
SELECT
    a.alert_key,
    a.account_id,
    a.event_time,
    a.details->>'model'                                          AS scoring_model,
    (a.details->'features'->>'amountZScore')::double precision   AS amount_z_score,
    (a.details->'features'->>'logAmountRatio')::double precision AS log_amount_ratio,
    (a.details->'features'->>'velocityRatio')::double precision  AS velocity_ratio,
    (a.details->'features'->>'newIp')::double precision          AS new_ip,
    (a.details->'features'->>'newCurrency')::double precision    AS new_currency,
    -- The label. TRUE = confirmed fraud, FALSE = confirmed false positive.
    (d.verdict = 'CONFIRMED_FRAUD')                              AS is_fraud,
    d.analyst,
    d.decided_at
FROM fraud_alerts a
JOIN dispositions d ON d.alert_key = a.alert_key
WHERE a.rule_id = 'ML_RISK_SCORE'
  -- UNKNOWN verdicts are stored but never trained on: "couldn't tell" is not a label.
  AND d.verdict IN ('CONFIRMED_FRAUD', 'LEGITIMATE');

COMMENT ON VIEW training_examples IS
    'Labeled feature rows for training the supervised risk model. Export with: '
    '\copy (SELECT * FROM training_examples) TO ''training.csv'' CSV HEADER';
