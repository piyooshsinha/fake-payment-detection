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
        rules["3 rules<br/>sliding event-time windows"]
        dedupe["Suppress<br/>repeat alerts"]
        parse --> watermark --> rules --> dedupe
    end

    postgres[("PostgreSQL · fraud_alerts<br/>system of record")]
    alertTopic[["Kafka · fraud-alerts<br/>keyed by subject"]]
    dlq[["Kafka · payments.dlq"]]
    downstream["Downstream consumers<br/>paging · case management"]

    client -->|"HTTPS + X-API-Key"| authn
    publish --> payments
    payments --> parse
    parse -.->|"unparseable or unevaluable"| dlq
    rules -.->|"too late for its window"| dlq
    dedupe --> postgres
    dedupe --> alertTopic
    alertTopic --> downstream
```

Postgres is the system of record; the `fraud-alerts` topic is how anything else finds out
without polling it. Both sinks are at-least-once, so both are deduplicated on `alertKey`.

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

    dlq[["payments.dlq<br/>dead-letter-unparseable · dead-letter-late"]]
    dedupe["suppress-repeat-alerts<br/>one incident, one alert"]
    pg[("fraud-alerts-postgres<br/>ON CONFLICT DO NOTHING")]
    topic["fraud-alerts-kafka"]

    source --> parse
    parse --> time
    time --> amount --> dedupe
    time --> velFilter --> velocity --> dedupe
    time --> ipFilter --> fanout --> dedupe
    parse -.->|"unparseable"| dlq
    velocity -.->|"late"| dlq
    dedupe --> pg
    dedupe --> topic
```

Two properties are load-bearing and easy to get wrong:

- **Exemption filters sit before the windows, not after.** An exempt settlement account would
  otherwise accumulate full window state that can never produce an alert — for a busy account
  that is the largest state in the job.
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

Everything in the table is configurable — see [Configuration](#configuration). Subjects can be
exempted per rule; see [Exemptions](#exemptions).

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
creates the `payments` (6 partitions) and `payments.dlq` (3 partitions) topics. Topics are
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
| `EXEMPT_ACCOUNTS` / `EXEMPT_IPS` | — | Exempt from every rule. |
| `EXEMPT_AMOUNT_ACCOUNTS`, `EXEMPT_VELOCITY_ACCOUNTS`, `EXEMPT_IP_FANOUT_IPS` | — | Exempt from one rule. |
| `ALERTS_PUBLISH_TO_KAFKA` | `true` | Also publish alerts to the `fraud-alerts` topic. |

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

**Metrics.** The ingestion service exposes `/actuator/health`, `/actuator/metrics`, and
`payments.published` / `payments.publish.failed` counters. The Flink job exposes standard
runtime metrics; watch checkpoint duration, `numRecordsOutPerSecond` on the dead-letter sink,
and the gap between `event_time` and `detected_at` in the alert table.

## Tests

```bash
mvn test
```

- `payment-common` — currency conversion, including the JPY threshold case.
- `payment-ingestion-service` — validation, event-time bounds, the publish-failure path,
  API key comparison, and the rate limiter against a hand-wound clock.
- `payment-processor` — each rule in isolation via Flink's operator test harnesses, plus
  `FraudDetectionPipelineTest`, which runs the whole detection graph on a local Flink cluster
  with real windows, watermarks, and state.

## Known gaps

Deliberately out of scope, and worth knowing before this goes anywhere near real money:

- **The default FX rates are still a static snapshot.** The provider interface, caching, and
  staleness handling are in place and tested; nobody has plugged in a rate vendor.
- **There is no machine learning here.** Detection is three hand-written rules with
  configurable thresholds — no model is trained, scored, or served anywhere in this repo. See
  [Where a model would attach](#where-a-model-would-attach).
- **Rules are static thresholds.** Exemptions exist, but there is no per-merchant or
  per-segment tuning and no feedback loop from analyst dispositions.
- **Auth is a shared secret per client.** Attribution and per-client limits work, but there is
  no rotation workflow, expiry, or audit trail. Real deployments should authenticate at the
  gateway.
- **Alerts are published, not acted on.** Nothing pages, assigns, or tracks disposition — the
  `fraud-alerts` topic is the seam where that would attach.
- **No schema registry.** The shared `Payment` type stops producer and consumer drifting
  within this repo, but a third producer could still publish something unexpected — it would
  land in the DLQ rather than break the job, which is the next best thing.
- **Single-broker, single-node infrastructure.** The compose stack is laptop-sized; production
  needs replication factor 3, `min.insync.replicas=2`, and durable checkpoint storage.

## Where a model would attach

Rules and models are complements, not alternatives: rules catch what you can articulate, a
model catches what you cannot, and rules stay as the explainable floor and the fallback for
when the model is unavailable. If one is added, the seam is the union point in the
[detection flow](#detection-flow) — a scoring operator alongside the three rules, emitting the
same `FraudAlert` through the same deduplicator and sinks, so idempotency, suppression, and
routing come for free.

What that needs, in rough order of difficulty:

1. **Labels.** Confirmed fraud and confirmed legitimate outcomes, joined back to payments.
   Chargebacks arrive weeks later, so the label set lags the traffic and the join is the real
   engineering. Nothing in this repo captures dispositions today — that is the actual blocker,
   and no amount of modelling work substitutes for it.
2. **Features with a point-in-time guarantee.** The window aggregates the rules already compute
   are reasonable features, but they must be reconstructed *as of the payment's event time*,
   not as of now, or the model trains on information it will not have at serving time.
3. **Serving.** Either a model embedded in the job for latency, or an async scoring service
   with a strict timeout and a rules-only fallback path. Both need the model version recorded
   on every alert.
4. **Monitoring.** Score distribution drift, feature drift, and precision measured against the
   labels from step 1 — a model nobody is measuring is a rule with worse explainability.

Skipping straight to step 3 is the common failure. Without labels there is nothing to train
and no way to know whether the model beats the thresholds already in place.
