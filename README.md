# Fake Payment Detection System

Real-time fraud detection over a payment stream: Spring Boot for ingestion, Kafka for
transport, Apache Flink for stateful stream processing, PostgreSQL for the alert store.

## Architecture

```mermaid
flowchart TB
    client["Client system"]

    subgraph ingestion["payment-ingestion-service · Spring Boot"]
        direction LR
        authn["API key auth<br/>per-client attribution"]
        limit["Rate limit<br/>token bucket"]
        validate["Validate<br/>amount · currency · IP · event time"]
        publish["Publish<br/>blocks until acks=all"]
        authn --> limit --> validate --> publish
    end

    payments[["Kafka · payments<br/>6 partitions, keyed by account"]]

    subgraph processor["payment-processor · Apache Flink"]
        direction LR
        parse["Parse<br/>+ validate"]
        watermark["Assign<br/>event time"]
        rules["3 rules + ML scorer<br/>windows · online model"]
        dedupe["Suppress<br/>repeat alerts"]
        parse --> watermark --> rules --> dedupe
    end

    postgres[("PostgreSQL<br/>fraud_alerts · dispositions")]
    alertTopic[["Kafka · fraud-alerts<br/>keyed by subject"]]
    dlq[["Kafka · payments.dlq"]]
    downstream["Analyst / case management"]

    client -->|"HTTPS + X-API-Key"| authn
    publish --> payments
    payments --> parse
    parse -.->|"unparseable or unevaluable"| dlq
    rules -.->|"too late for its window"| dlq
    dedupe --> postgres
    dedupe --> alertTopic
    alertTopic --> downstream

    %% The label loop: analysts judge alerts, verdicts flow back as training labels.
    downstream -->|"verdict"| dispositionApi["POST /api/v1/dispositions"]
    dispositionApi --> dispTopic[["Kafka · alert-dispositions"]]
    dispTopic --> processor
    processor -.->|"dispositions table"| postgres
    postgres -.->|"training_examples view"| training["scripts/train_model.py"]
    training -.->|"model.properties"| rules
```

Postgres is the system of record; the `fraud-alerts` topic is how anything else finds out
without polling it. Both alert sinks are at-least-once, so both are deduplicated on `alertKey`.

The dashed path is the ML feedback loop: an analyst's verdict on an alert becomes a label, the
label joins that alert's stored features into a training example, and a retrained model scores
future payments. It runs continuously and needs no code change — only new labels.

### Ingestion flow

The API blocks until Kafka has durably accepted the payment. A fire-and-forget publish returns
success while the broker is unreachable and the payment sits in the producer's accumulator —
the caller is told it was accepted and no rule ever sees it.

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant A as Ingestion service
    participant K as Kafka

    C->>A: POST /api/v1/payments
    A->>A: Authenticate, resolve client id
    A->>A: Rate limit per client

    alt Invalid input
        A-->>C: 400 with offending fields
    else Unknown API key
        A-->>C: 401
    else Accepted
        A->>A: Stamp transactionId, event time, sourceClientId
        A->>K: Publish, keyed by accountId
        K-->>A: acks=all
        alt Broker acknowledged
            A-->>C: 202 Accepted + transactionId
        else Timeout or rejection
            A-->>C: 503 — not recorded, retry same transactionId
        end
    end
```

### Detection flow

Operator names match the Flink job graph, so a name here is greppable in the Flink UI and in
`FraudDetectionJob`. Every operator carries an explicit `uid` so savepoints survive edits.

```mermaid
flowchart TD
    source["payments-kafka<br/>resumes from committed offsets"]
    parse["parse-payment"]
    time["assign-event-time<br/>bounded out-of-orderness + idleness"]

    amount["rule-amount-threshold<br/>converts to USD first"]
    velFilter["filter-velocity-exemptions"]
    velocity["rule-account-velocity<br/>sliding 60s / 10s"]
    ipFilter["filter-has-ip<br/>+ IP exemptions"]
    fanout["rule-ip-account-fanout<br/>sliding 300s / 60s"]
    mlFilter["filter-ml-exemptions"]
    mlFeatures["ml-feature-extraction<br/>per-account baseline in state"]
    mlScore["rule-ml-risk-score<br/>scorer ≥ threshold"]

    dlq[["payments.dlq<br/>dead-letter-unparseable · dead-letter-late"]]
    dedupe["suppress-repeat-alerts<br/>one incident, one alert"]
    pg[("fraud-alerts-postgres<br/>ON CONFLICT DO NOTHING")]
    topic["fraud-alerts-kafka"]

    source --> parse
    parse --> time
    time --> amount --> dedupe
    time --> velFilter --> velocity --> dedupe
    time --> ipFilter --> fanout --> dedupe
    time --> mlFilter --> mlFeatures --> mlScore --> dedupe
    parse -.->|"unparseable"| dlq
    velocity -.->|"late"| dlq
    dedupe --> pg
    dedupe --> topic
```

Three properties are load-bearing and easy to get wrong:

- **Exemption filters sit before the windows and the ML state, not after.** An exempt settlement
  account would otherwise accumulate full window and baseline state that can never produce an
  alert — for a busy account that is the largest state in the job.
- **The ML branch is just another producer into the same union.** Feature extraction is keyed
  and stateful; scoring is a stateless step after it, so the model swaps without touching state,
  and its alert flows through the same suppression and sinks as the rules.
- **Suppression sits after the union, keyed by rule and subject.** Sliding windows mean one
  burst matches every overlapping window it falls in; without this, a single incident pages an
  analyst six times, and the usual result is that someone mutes the rule.

## Modules

| Module | What it does |
| --- | --- |
| `payment-common` | The `Payment` wire format and currency conversion, shared so producer and consumer cannot drift. |
| `payment-ingestion-service` | REST API. Validates, authenticates, rate limits, and publishes to Kafka — returning only once the broker has acknowledged the write. |
| `payment-processor` | Flink job. Parses, applies the rules over event-time windows, deduplicates, and writes alerts idempotently. |

## Detection rules

| Rule | Fires when | Default |
| --- | --- | --- |
| `AMOUNT_THRESHOLD` | A single payment exceeds the threshold **after conversion to USD**. | > $10,000 |
| `ACCOUNT_VELOCITY` | One account makes more than N payments inside a sliding window. | > 5 per minute |
| `IP_ACCOUNT_FANOUT` | More than N distinct accounts pay from one address inside a sliding window. | > 3 per 5 minutes |
| `ML_RISK_SCORE` | A payment's risk score exceeds the alert threshold. | score > 0.5 |

The first three are hand-written thresholds — explainable, and the floor detection always
falls back to. `ML_RISK_SCORE` is a learned model that catches what thresholds cannot; see
[Machine learning](#machine-learning). Everything is configurable — see
[Configuration](#configuration) — and every rule, the model included, can be
[exempted](#exemptions) per subject.

Three properties are worth calling out, because each is a bug in the obvious implementation:

- **Amounts are converted before comparison.** Comparing a raw amount against a dollar
  threshold flags ¥10,001 (about $67) as fraud, and the same mistake in reverse lets genuinely
  large payments through. Rates come from a pluggable provider — see
  [Exchange rates](#exchange-rates).
- **Windows slide, and run on event time.** With one-minute *tumbling* windows, five payments
  at 11:59:50 and five at 12:00:10 are ten payments in twenty seconds that land in two windows
  and trigger nothing. Sliding windows see the burst wherever it falls. Event time (from the
  payment, not the clock) means a replay produces the same alerts as the original run, and a
  consumer-lag spike does not silently redefine "within a minute".
- **Repeat findings are suppressed.** Overlapping windows report one incident many times over.
  `AlertDeduplicator` emits the first finding per subject per rule per suppression interval, so
  one incident pages an analyst once.

### Exemptions

A payroll account legitimately moves six figures, a settlement account legitimately makes
hundreds of payments a minute, and a corporate NAT gateway legitimately fronts thousands of
accounts. Without exemptions those three fire every window forever, and the usual outcome is
that someone mutes the whole rule.

```bash
EXEMPT_ACCOUNTS=internal-treasury        # every rule
EXEMPT_VELOCITY_ACCOUNTS=settlement-1    # velocity only — still amount-checked
EXEMPT_IP_FANOUT_IPS=10.0.0.1            # the office NAT gateway
```

Exemptions are per rule by design: exempting an account from velocity must not stop the amount
rule watching it. Velocity and fan-out exemptions are applied *before* the window, so an exempt
high-volume account does not accumulate window state that could never produce an alert.

Configuration is the right home at this size. Past a handful, move them to a table with an
owner, a reason, and an expiry — otherwise an exemption granted during an incident quietly
becomes permanent.

### Exchange rates

`CurrencyConverter` reads from an `ExchangeRateProvider` and caches for a refresh interval. The
default is a static snapshot; point it at a real FX service with
`CurrencyConverter.withProvider(provider, refreshInterval, maxStaleness)`.

The failure behaviour is the interesting part. A refresh failure is survivable — the last
known-good table keeps serving, because an FX outage should not stop fraud detection — but
staleness is bounded. Past `maxStaleness` conversion throws and those payments go to the
dead-letter topic, because clearing or flagging a payment on last month's rate is a decision
nobody can defend. A failing provider is retried once per interval, not once per payment.

## Machine learning

The model is a fourth signal beside the three rules, not a replacement for them. Rules catch
what you can articulate and stay explainable; the model catches what you cannot. The rules
remain the floor detection falls back to, and the model's own alerts carry their reasons, so
nothing here is a black box an analyst has to trust blindly.

The system starts with a hard constraint: **no labels**. There is no history of confirmed fraud
to train a classifier on. That constraint shapes everything below — the model that ships works
without labels, and a second loop exists precisely to produce them.

### What ships today: an unsupervised, online scorer

Every payment is scored against **its own account's learned baseline**, built one payment at a
time in Flink state — exponentially weighted amount statistics, inter-arrival velocity, and
novelty of the source IP and currency. No batch job, no labels, no external model. "This
account has never behaved like this before" is a signal you can compute from the account's own
stream, and it catches account-takeover and dormant-account reactivation, which fixed thresholds
miss entirely.

The scorer combines those features through an interpretable logistic function and emits an
`ML_RISK_SCORE` alert when the risk clears the threshold. Two guards matter: below a warmup
count an account has no baseline and is never scored (or every new customer's first payment
would flag), and only deviations in the risky direction count (a payment far *smaller* than
usual is not suspicious).

### The supervised seam, for when labels exist

`LogisticRegressionScorer` reads a trained model over the **same feature vector** the
unsupervised scorer uses — one feature definition, so there is no training/serving skew — and is
selected with `ML_MODEL=logistic ML_MODEL_FILE=...`. If the file is missing it falls back to the
unsupervised scorer rather than taking detection down. Logistic regression on purpose: linear,
so its per-feature contributions stay exact and explainable, and it retrains in seconds. Swap in
gradient boosting or an ONNX-exported model behind the same `RiskScorer` interface once label
volume justifies losing that explainability.

### The label loop, which makes the supervised model possible

```mermaid
flowchart LR
    alert["ML alert<br/>features stored in details"] --> analyst["Analyst reviews"]
    analyst -->|"POST /api/v1/dispositions"| topic[["Kafka<br/>alert-dispositions"]]
    topic --> table[("dispositions table")]
    alert -.->|"features"| view["training_examples view"]
    table -.->|"label"| view
    view --> train["train_model.py"]
    train -->|"model.properties"| model["logistic scorer"]
    model -.-> alert
```

Each ML alert records its exact feature vector. An analyst judges the alert through the
dispositions endpoint; the verdict becomes a label; the `training_examples` view joins the
stored features to the label; `scripts/train_model.py` fits a model; the job loads it. The
features the model trains on are byte-for-byte what the live scorer emitted, so the loop cannot
drift out of sync with itself.

To actually train once labels have accumulated:

```bash
docker compose exec -T postgres \
  psql -U "$DB_USERNAME" -d "$DB_NAME" \
  -c "\copy (SELECT * FROM training_examples) TO STDOUT CSV HEADER" > training.csv

python3 scripts/train_model.py training.csv --out risk-model.properties
# then run the job with ML_MODEL=logistic ML_MODEL_FILE=risk-model.properties
```

One honest caveat: only payments the scorer already alerted on get labeled, so the supervised
model learns to rank *within its own alerts*, not across all traffic. That is the standard
bootstrap for a fraud model starting from zero labels; broadening it means occasionally
dispositioning a sample of un-alerted payments too. The script refuses to train on too few
labels or a single class, because a model fit on a handful of examples is worse than the
unsupervised scorer it would replace.

## Prerequisites

- Docker and Docker Compose
- **Java 17** — what Flink 1.18 and Spring Boot 3.2 are supported on. The build targets
  bytecode 17 and has been run successfully on JDK 26, but that combination is not supported
  by either project; use 17 for anything real.
- Maven 3.8+

## Getting started

### 1. Configure

```bash
cp .env.example .env
```

Edit `.env` and set at least `DB_PASSWORD` and `API_KEYS`. Nothing has a default credential:
the compose file refuses to start without `DB_PASSWORD`, the Flink job refuses to start
without it, and the ingestion service refuses to start with authentication enabled and no keys
configured. A missing environment variable should stop a payments system, not quietly open it.

### 2. Start the infrastructure

```bash
docker compose up -d
```

This brings up Zookeeper, Kafka, and Postgres, waits for each to pass a health check, and
creates the topics: `payments` (6 partitions), `payments.dlq`, `fraud-alerts`, and
`alert-dispositions` (compacted, so the latest verdict per alert never ages out). Topics are
created explicitly because auto-creation gives one partition, which caps the Flink job at
parallelism 1 regardless of how it is configured.

### 3. Build

```bash
mvn clean install
```

Builds all three modules in dependency order and runs the tests.

### 4. Run the ingestion service

```bash
cd payment-ingestion-service
set -a && source ../.env && set +a
mvn spring-boot:run
```

`POST http://localhost:8080/api/v1/payments`, `X-API-Key` required.

### 5. Run the Flink processor

Locally, in-process:

```bash
cd payment-processor
set -a && source ../.env && set +a
mvn -Pdev exec:exec
```

Two details worth knowing, because both fail confusingly otherwise:

- **`-Pdev` is required.** Flink's runtime is `provided` scope so it stays out of the shaded
  jar — the cluster supplies it — which also keeps it off the local run classpath. Without the
  profile the job dies with `ClassNotFoundException` on `SerializationSchema`.
- **`exec:exec`, not `exec:java`.** `exec:java` runs the job inside Maven's JVM behind an
  isolated classloader that Flink's JobMaster cannot see through, and submission fails with
  `ClassNotFoundException: org.apache.flink.api.common.ExecutionConfig`. `exec:exec` forks a
  clean JVM.

Local runs are configured from the environment; the flags below are for the cluster path.

Against a real cluster:

```bash
mvn clean package                    # produces the shaded job jar
flink run -d target/payment-processor-1.0.0-SNAPSHOT.jar \
    --kafka.bootstrap-servers kafka:9092 \
    --jdbc.url jdbc:postgresql://postgres:5432/fraud_db \
    --jdbc.password "${DB_PASSWORD}" \
    --parallelism 4
```

### 6. Exercise it

```bash
./test-system.sh
```

Sends traffic that should trigger each rule, traffic that should not (including the JPY case),
and input the API is expected to reject. It prints a pass/fail line per case.

Windowed alerts take up to a minute to appear — they only fire once the watermark passes the
end of the window.

```bash
docker compose exec postgres psql -U "$DB_USERNAME" -d "$DB_NAME" -c "
  SELECT rule_id, subject_id, trigger_value, trigger_unit, reason, event_time
  FROM fraud_alerts ORDER BY event_time DESC LIMIT 20;"
```

## API

```
POST /api/v1/payments
X-API-Key: <key>
Content-Type: application/json

{
  "transactionId": "optional-idempotency-key",
  "accountId":     "user123",
  "amount":        150.00,
  "currency":      "USD",
  "ipAddress":     "192.168.1.1",
  "timestamp":     1721390400000
}
```

| Status | Meaning |
| --- | --- |
| `202 Accepted` | Durably written to Kafka. Body carries the `transactionId` — generated here if you did not supply one, so keep it. |
| `400 Bad Request` | Validation failed. Body names the offending fields. |
| `401 Unauthorized` | Missing or unknown API key. |
| `429 Too Many Requests` | Rate limited. |
| `503 Service Unavailable` | **The payment was not recorded.** Retry with the same `transactionId`. |

To label an alert (the ML loop), an analyst submits a verdict:

```
POST /api/v1/dispositions
X-API-Key: <key>
Content-Type: application/json

{
  "alertKey":  "ML_RISK_SCORE:9f3c...",
  "verdict":   "CONFIRMED_FRAUD",        // or LEGITIMATE, or UNKNOWN
  "reason":    "card testing pattern"
}
```

Returns `202 RECORDED`; the authenticated client is stamped on as the analyst, so every label
is attributable. The same validation and 503-on-not-recorded semantics as payments apply — a
dropped label silently trains the model on an incomplete picture.

API keys are configured as `clientId:secret` pairs. The client id is what rate limits are
billed to, what appears in the logging MDC for every request, and what is stamped onto the
payment as `sourceClientId` — so an alert can be traced back to the system that submitted it,
which is the first question anyone asks about one. A bare secret with no client id is rejected
at startup.

The 503 case is the one that matters. `KafkaTemplate.send` is asynchronous, so publishing
fire-and-forget returns success while the broker is unreachable and the payment is still in
the producer's accumulator — the caller is told the payment was accepted and no rule ever sees
it. The service blocks until the broker acknowledges, and reports failure when it does not.

Validation is strict for the same reason: downstream is a streaming job with no way to ask for
a correction. A null `accountId` becomes a null partition key, destroying the per-account
ordering the velocity rule depends on; a timestamp far in the future drags the watermark
forward and causes genuine payments arriving afterwards to be dropped as late.

## Configuration

Both services read environment variables (see `.env.example`); the Flink job also accepts
`--flag value` arguments, which take precedence.

### Ingestion service

| Variable | Default | Notes |
| --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | |
| `API_KEYS` | — | Comma-separated `clientId:secret` pairs. Required unless auth is disabled. |
| `API_KEY_AUTH_ENABLED` | `true` | Disable only behind a gateway that authenticates. |
| `RATE_LIMIT_RPM` / `RATE_LIMIT_BURST` | `600` / `100` | Per instance, per authenticated client. |
| `PUBLISH_TIMEOUT_MS` | `25000` | How long a request waits for the broker acknowledgement. |

The producer runs with `acks=all` and idempotence enabled. The rate limiter is in-memory and
per-instance — a backstop against one runaway client, not a fleet-wide quota.

### Flink job

| Flag / variable | Default | Notes |
| --- | --- | --- |
| `--jdbc.password` / `DB_PASSWORD` | — | Required; the job will not start without it. |
| `--rule.amount.threshold` / `RULE_AMOUNT_THRESHOLD` | `10000` | In USD, after conversion. |
| `--rule.velocity.max-transactions` / `RULE_VELOCITY_MAX` | `5` | |
| `--rule.velocity.window-seconds` / `-slide-seconds` | `60` / `10` | |
| `--rule.ip-fanout.max-accounts` / `RULE_IP_FANOUT_MAX` | `3` | |
| `--rule.ip-fanout.window-seconds` / `-slide-seconds` | `300` / `60` | |
| `--time.max-out-of-orderness-seconds` | `5` | Watermark lag tolerance. |
| `--time.allowed-lateness-seconds` | `30` | Later than this and the payment is dead-lettered. |
| `--checkpoint.interval-ms` / `--checkpoint.dir` | `10000` / `file:///tmp/flink-checkpoints` | Use durable storage in production. |
| `--parallelism` | `2` | Do not exceed the `payments` partition count. |
| `EXEMPT_ACCOUNTS` / `EXEMPT_IPS` | — | Exempt from every rule (including the model). |
| `EXEMPT_AMOUNT_ACCOUNTS`, `EXEMPT_VELOCITY_ACCOUNTS`, `EXEMPT_IP_FANOUT_IPS` | — | Exempt from one rule. |
| `ALERTS_PUBLISH_TO_KAFKA` | `true` | Also publish alerts to the `fraud-alerts` topic. |
| `ML_ENABLED` | `true` | Run the risk scorer as a fourth signal. |
| `ML_MODEL` / `ML_MODEL_FILE` | `unsupervised` / — | `logistic` loads a trained model file; missing file falls back to unsupervised. |
| `ML_ALERT_THRESHOLD` | `0.5` | Risk score at or above which an `ML_RISK_SCORE` alert fires. |
| `ML_WARMUP_PAYMENTS` / `ML_EWMA_ALPHA` | `5` / `0.2` | Payments before an account is scored; how fast its baseline adapts. |
| `DISPOSITION_CAPTURE_ENABLED` | `true` | Consume `alert-dispositions` and write the label store. |

## Operational notes

**Recovery.** Checkpointing is on, the Kafka source resumes from committed offsets (falling
back to the earliest offset only on a first run), and the restart strategy is exponential
backoff. Starting from `latest` — the obvious choice — silently drops every payment that
arrived while the job was restarting.

**Duplicate alerts.** The JDBC sink is at-least-once, so recovery replays alerts already
written. Every alert carries a deterministic `alert_key` with a unique constraint, and the
insert is `ON CONFLICT DO NOTHING`, making a replay a no-op.

**Bad records.** Anything the processor cannot parse or evaluate — malformed JSON, missing
fields, an unknown currency, a payment too late for its window — goes to `payments.dlq` with a
reason and the original payload. Throwing instead would fail the task, and Flink would restart,
replay the same record, and throw again: a single bad message crash-loops the job forever while
no payments are evaluated.

```bash
docker compose exec kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 --topic payments.dlq --from-beginning --timeout-ms 5000
```

A steady trickle here usually means a producer changed its payload shape. A burst of `LATE`
entries usually means a producer's clock is wrong or the job is lagging.

**Savepoints.** Every operator has an explicit `uid`. Flink derives state handles from them;
without them any edit to the job graph invalidates existing savepoints, and the job can only be
restarted by discarding its state — which for the windowed rules means losing every in-flight
detection.

**Alert routing.** Postgres is the system of record; alerts are also published to the
`fraud-alerts` topic, keyed by subject so everything about one account or address arrives in
order. That is how anything else — paging, case management, an analyst UI — gets told without
polling the database. Delivery is at-least-once, so consumers must deduplicate on `alertKey`
exactly as the database does.

```bash
docker compose exec kafka kafka-console-consumer \
  --bootstrap-server kafka:29092 --topic fraud-alerts --from-beginning --timeout-ms 5000
```

**The model.** Every `ML_RISK_SCORE` alert carries its model id, score, feature vector, and
per-feature contributions in `details`. When the alert rate shifts, that is enough to tell a
retrained model from a change in traffic. Watch the score distribution and, once labels exist,
precision measured against the dispositions — a model nobody is measuring is a rule with worse
explainability. Retraining is a data task, not a deploy: export `training_examples`, run
`scripts/train_model.py`, point `ML_MODEL_FILE` at the result.

**Metrics.** The ingestion service exposes `/actuator/health`, `/actuator/metrics`, and
`payments.published` / `payments.publish.failed` / `dispositions.recorded` counters. The Flink
job exposes standard runtime metrics; watch checkpoint duration, `numRecordsOutPerSecond` on the
dead-letter sink, and the gap between `event_time` and `detected_at` in the alert table.

## Tests

```bash
mvn test
```

- `payment-common` — currency conversion, including the JPY threshold case and the rate-refresh
  and staleness behaviour.
- `payment-ingestion-service` — validation, event-time bounds, the publish-failure path, API key
  comparison and attribution, the rate limiter against a hand-wound clock, and the disposition
  endpoint.
- `payment-processor` — each rule in isolation via Flink's operator test harnesses; the ML core
  end to end (online statistics, both scorers, feature extraction in a keyed harness, the
  scoring rule); and two MiniCluster tests, `FraudDetectionPipelineTest` and `MlRiskPipelineTest`,
  that run the detection graph and the ML branch on a local Flink cluster with real windows,
  watermarks, and state.

Over 170 tests in total.

## Known gaps

Deliberately out of scope, and worth knowing before this goes anywhere near real money:

- **The default FX rates are still a static snapshot.** The provider interface, caching, and
  staleness handling are in place and tested; nobody has plugged in a rate vendor.
- **The supervised model has not been trained on real labels.** The whole loop — feature
  storage, disposition capture, the training join, the training script, and model loading — is
  built and tested, but until analysts actually disposition alerts, the unsupervised scorer is
  what runs. That is correct, not a gap in the machinery: with zero labels there is nothing to
  train, and the script refuses to pretend otherwise.
- **ML features are computed in arrival order, not strictly by event time.** Feature extraction
  folds each payment into the baseline as it arrives; under the small bounded out-of-orderness
  the pipeline tolerates this is close enough, but it is not the point-in-time-exact
  reconstruction a stricter training/serving guarantee would demand.
- **Auth is a shared secret per client.** Attribution and per-client limits work, but there is
  no rotation workflow, expiry, or audit trail. Real deployments should authenticate at the
  gateway.
- **Alerts are published, not acted on.** The `fraud-alerts` topic and the disposition endpoint
  are the seams a case-management UI would attach to; there is no UI here.
- **No schema registry.** The shared `Payment` type stops producer and consumer drifting
  within this repo, but a third producer could still publish something unexpected — it would
  land in the DLQ rather than break the job, which is the next best thing.
- **Single-broker, single-node infrastructure.** The compose stack is laptop-sized; production
  needs replication factor 3, `min.insync.replicas=2`, and durable checkpoint storage.

Skipping straight to step 3 is the common failure. Without labels there is nothing to train
and no way to know whether the model beats the thresholds already in place.
