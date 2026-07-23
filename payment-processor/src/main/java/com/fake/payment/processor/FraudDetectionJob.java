package com.fake.payment.processor;

import com.fake.payment.common.CurrencyConverter;
import com.fake.payment.common.Payment;
import com.fake.payment.processor.alerts.AlertDeduplicator;
import com.fake.payment.processor.alerts.FraudAlertJdbcSink;
import com.fake.payment.processor.alerts.FraudAlertKafkaSerializer;
import com.fake.payment.processor.config.JobConfig;
import com.fake.payment.processor.ml.FeatureExtractionFunction;
import com.fake.payment.processor.ml.RiskScorers;
import com.fake.payment.processor.model.FraudAlert;
import com.fake.payment.processor.parse.ParsePaymentFunction;
import com.fake.payment.processor.parse.PaymentToDeadLetterJson;
import com.fake.payment.processor.model.Rules;
import com.fake.payment.processor.rules.AmountRule;
import com.fake.payment.processor.rules.ExemptionPolicy;
import com.fake.payment.processor.rules.IpFanoutRule;
import com.fake.payment.processor.rules.RiskScoreRule;
import com.fake.payment.processor.rules.VelocityRule;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.util.OutputTag;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

/**
 * Reads payments from Kafka, applies the fraud rules, and writes findings to Postgres.
 *
 * <p>Operator names and uids are set explicitly throughout. Flink derives state handles from
 * uids; without them, any edit to the job graph invalidates existing savepoints and the job
 * can only be restarted by discarding its state — which for windowed rules means losing every
 * in-flight detection.
 */
public class FraudDetectionJob {

    private static final Logger log = LoggerFactory.getLogger(FraudDetectionJob.class);

    /** Payments that arrived after their window had already been emitted. */
    static final OutputTag<Payment> LATE_PAYMENTS = new OutputTag<>("late-payments") {
    };

    public static void main(String[] args) throws Exception {
        JobConfig config = JobConfig.from(args);
        log.info("Starting fraud detection with {}", config);

        StreamExecutionEnvironment env = createEnvironment(config);
        buildPipeline(env, config, CurrencyConverter.withDefaultRates());
        env.execute("Fake Payment Detection Job");
    }

    private static StreamExecutionEnvironment createEnvironment(JobConfig config) {
        Configuration conf = new Configuration();
        // Restart on failure with backoff instead of dying: a transient Kafka or Postgres
        // outage should not require an operator to resubmit the job. Set by config key rather
        // than the typed ConfigOptions, whose value types have shifted across Flink releases.
        conf.setString("restart-strategy.type", "exponential-delay");
        conf.setString("restart-strategy.exponential-delay.initial-backoff", "1 s");
        conf.setString("restart-strategy.exponential-delay.max-backoff", "2 min");
        conf.setString("restart-strategy.exponential-delay.backoff-multiplier", "2.0");
        conf.setString("restart-strategy.exponential-delay.reset-backoff-threshold", "10 min");
        conf.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, config.checkpointDir());

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(conf);
        env.setParallelism(config.parallelism());

        // Without checkpointing there is no consistent state to restart from and Kafka offsets
        // are never committed on a schedule the job can recover to: a crash silently loses
        // every payment that arrived while the job was down.
        env.enableCheckpointing(config.checkpointIntervalMs());
        CheckpointConfig checkpoints = env.getCheckpointConfig();
        checkpoints.setMinPauseBetweenCheckpoints(config.checkpointIntervalMs() / 2);
        checkpoints.setCheckpointTimeout(Duration.ofMinutes(5).toMillis());
        checkpoints.setMaxConcurrentCheckpoints(1);
        checkpoints.setTolerableCheckpointFailureNumber(3);
        checkpoints.setExternalizedCheckpointCleanup(
                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        return env;
    }

    /** Package-private so tests can build the same graph against their own sources and sinks. */
    static void buildPipeline(StreamExecutionEnvironment env, JobConfig config, CurrencyConverter converter) {
        DataStream<String> raw = env.fromSource(
                        buildSource(config), WatermarkStrategy.noWatermarks(), "payments-kafka")
                .uid("payments-kafka-source");

        DataStream<FraudAlert> alerts = detect(raw, config, converter, buildDeadLetterSink(config));

        alerts.addSink(FraudAlertJdbcSink.create(config))
                .name("fraud-alerts-postgres")
                .uid("fraud-alerts-postgres-sink");

        if (config.publishAlertsToKafka()) {
            alerts.sinkTo(buildAlertSink(config))
                    .name("fraud-alerts-kafka")
                    .uid("fraud-alerts-kafka-sink");
        }

        if (config.dispositionCaptureEnabled()) {
            captureDispositions(env, config);
        }
    }

    /**
     * The label loop, folded into the same job so the whole platform is one deployable: read
     * analyst verdicts off Kafka and write them to the dispositions table, where the training
     * join marries each to its alert's stored features. Independent of the detection graph — its
     * own source, its own sink — so it is guarded by a flag and never interferes with detection.
     */
    private static void captureDispositions(StreamExecutionEnvironment env, JobConfig config) {
        SingleOutputStreamOperator<com.fake.payment.common.Disposition> dispositions = env
                .fromSource(buildDispositionSource(config), WatermarkStrategy.noWatermarks(),
                        "dispositions-kafka")
                .uid("dispositions-kafka-source")
                .process(new com.fake.payment.processor.disposition.ParseDispositionFunction())
                .name("parse-disposition")
                .uid("parse-disposition");

        dispositions.getSideOutput(com.fake.payment.processor.disposition.ParseDispositionFunction.DEAD_LETTER)
                .sinkTo(buildDeadLetterSink(config))
                .name("dead-letter-disposition")
                .uid("dead-letter-disposition");

        dispositions.addSink(com.fake.payment.processor.disposition.DispositionJdbcSink.create(config))
                .name("dispositions-postgres")
                .uid("dispositions-postgres-sink");
    }

    /**
     * The detection graph itself, independent of where records come from or go — which is what
     * makes it testable without a broker.
     */
    public static DataStream<FraudAlert> detect(DataStream<String> raw,
                                                JobConfig config,
                                                CurrencyConverter converter,
                                                KafkaSink<String> deadLetterSink) {

        SingleOutputStreamOperator<Payment> parsed = raw
                .process(new ParsePaymentFunction(converter))
                .name("parse-payment")
                .uid("parse-payment");

        if (deadLetterSink != null) {
            parsed.getSideOutput(ParsePaymentFunction.DEAD_LETTER)
                    .sinkTo(deadLetterSink)
                    .name("dead-letter-unparseable")
                    .uid("dead-letter-unparseable");
        }

        // Event time, not processing time: with processing time the same replayed input
        // produces different alerts on every run, and a consumer lag spike silently rewrites
        // which payments count as "within a minute of each other".
        DataStream<Payment> payments = parsed
                .assignTimestampsAndWatermarks(WatermarkStrategy
                        .<Payment>forBoundedOutOfOrderness(config.maxOutOfOrderness())
                        .withTimestampAssigner((payment, recordTimestamp) -> payment.getTimestamp())
                        // Without this, one idle partition holds the watermark back and no
                        // window ever fires.
                        .withIdleness(Duration.ofMinutes(1)))
                .name("assign-event-time")
                .uid("assign-event-time");

        ExemptionPolicy exemptions = config.exemptions();

        DataStream<FraudAlert> amountAlerts = payments
                .process(new AmountRule(config.amountThresholdBaseCurrency(), converter, exemptions))
                .name("rule-amount-threshold")
                .uid("rule-amount-threshold");

        SingleOutputStreamOperator<FraudAlert> velocityAlerts = payments
                // Filtered before the window rather than at alert time: an exempt settlement
                // account would otherwise keep full window state that can never produce an
                // alert, which for a busy account is the largest state in the job.
                .filter(payment -> !exemptions.isExempt(
                        Rules.ACCOUNT_VELOCITY, Rules.SUBJECT_ACCOUNT, payment.getAccountId()))
                .name("filter-velocity-exemptions")
                .uid("filter-velocity-exemptions")
                .keyBy(Payment::getAccountId)
                .window(SlidingEventTimeWindows.of(
                        toFlinkTime(config.velocityWindow()), toFlinkTime(config.velocitySlide())))
                .allowedLateness(toFlinkTime(config.allowedLateness()))
                .sideOutputLateData(LATE_PAYMENTS)
                .aggregate(new VelocityRule.CountAggregate(converter),
                        new VelocityRule.AlertWindowFunction(config.velocityMaxTransactions()))
                .name("rule-account-velocity")
                .uid("rule-account-velocity");

        SingleOutputStreamOperator<FraudAlert> ipFanoutAlerts = payments
                // A null key would fail at keyBy, and a payment without a source address
                // simply has nothing for this rule to correlate on.
                .filter(payment -> payment.getIpAddress() != null && !payment.getIpAddress().isBlank()
                        && !exemptions.isExempt(
                                Rules.IP_ACCOUNT_FANOUT, Rules.SUBJECT_IP, payment.getIpAddress()))
                .name("filter-has-ip")
                .uid("filter-has-ip")
                .keyBy(Payment::getIpAddress)
                .window(SlidingEventTimeWindows.of(
                        toFlinkTime(config.ipFanoutWindow()), toFlinkTime(config.ipFanoutSlide())))
                .allowedLateness(toFlinkTime(config.allowedLateness()))
                .aggregate(new IpFanoutRule.DistinctAccountsAggregate(),
                        new IpFanoutRule.AlertWindowFunction(config.ipFanoutMaxAccounts()))
                .name("rule-ip-account-fanout")
                .uid("rule-ip-account-fanout");

        if (deadLetterSink != null) {
            // Payments dropped for lateness are evidence of an upstream problem. Silently
            // discarding them is how a broken producer clock goes unnoticed for a week.
            velocityAlerts.getSideOutput(LATE_PAYMENTS)
                    .map(new PaymentToDeadLetterJson("LATE"))
                    .name("late-payment-envelope")
                    .uid("late-payment-envelope")
                    .sinkTo(deadLetterSink)
                    .name("dead-letter-late")
                    .uid("dead-letter-late");
        }

        DataStream<FraudAlert> ruleAlerts = amountAlerts.union(velocityAlerts, ipFanoutAlerts);
        DataStream<FraudAlert> allAlerts = config.mlEnabled()
                ? ruleAlerts.union(mlRiskAlerts(payments, config, converter, exemptions))
                : ruleAlerts;

        return allAlerts
                .keyBy(FraudAlert::suppressionKey)
                .process(new AlertDeduplicator(config.alertStateTtl()))
                .name("suppress-repeat-alerts")
                .uid("suppress-repeat-alerts");
    }

    /**
     * The ML branch. A fourth signal beside the three rules: every payment gets a risk score
     * from the account's own learned baseline, and a score over the threshold becomes an alert
     * that flows through the same deduplication and sinks as everything else.
     *
     * <p>Feature extraction is keyed by account (it needs per-account state); scoring is a
     * stateless map after it, so the model can be swapped without touching state. Exempt
     * accounts are filtered before the keyed operator so they accumulate no state — the same
     * reason the velocity rule filters early.
     */
    private static DataStream<FraudAlert> mlRiskAlerts(DataStream<Payment> payments, JobConfig config,
                                                       CurrencyConverter converter, ExemptionPolicy exemptions) {
        return payments
                .filter(payment -> !exemptions.isExempt(
                        Rules.ML_RISK_SCORE, Rules.SUBJECT_ACCOUNT, payment.getAccountId()))
                .name("filter-ml-exemptions")
                .uid("filter-ml-exemptions")
                .keyBy(Payment::getAccountId)
                .process(new FeatureExtractionFunction(converter, config.mlEwmaAlpha(),
                        config.mlWarmupPayments(), config.mlIpCap(), config.mlCurrencyCap(),
                        config.mlStateTtl()))
                .name("ml-feature-extraction")
                .uid("ml-feature-extraction")
                .process(new RiskScoreRule(RiskScorers.fromConfig(config), config.mlAlertThreshold(),
                        exemptions, config.mlSuppression()))
                .name("rule-ml-risk-score")
                .uid("rule-ml-risk-score");
    }

    private static KafkaSource<String> buildSource(JobConfig config) {
        return KafkaSource.<String>builder()
                .setBootstrapServers(config.kafkaBootstrapServers())
                .setTopics(config.paymentsTopic())
                .setGroupId(config.consumerGroupId())
                // Resume where this consumer group left off, and only fall back to the start
                // of the topic on a first run. `latest()` silently drops everything that
                // arrived while the job was restarting.
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .setProperty("partition.discovery.interval.ms", "60000")
                .build();
    }

    private static KafkaSource<String> buildDispositionSource(JobConfig config) {
        return KafkaSource.<String>builder()
                .setBootstrapServers(config.kafkaBootstrapServers())
                .setTopics(config.dispositionsTopic())
                .setGroupId(config.consumerGroupId() + "-dispositions")
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();
    }

    private static KafkaSink<FraudAlert> buildAlertSink(JobConfig config) {
        return KafkaSink.<FraudAlert>builder()
                .setBootstrapServers(config.kafkaBootstrapServers())
                .setRecordSerializer(new FraudAlertKafkaSerializer(config.alertsTopic()))
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();
    }

    private static KafkaSink<String> buildDeadLetterSink(JobConfig config) {
        return KafkaSink.<String>builder()
                .setBootstrapServers(config.kafkaBootstrapServers())
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(config.deadLetterTopic())
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();
    }

    private static Time toFlinkTime(Duration duration) {
        return Time.milliseconds(duration.toMillis());
    }
}
