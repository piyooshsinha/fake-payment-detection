package com.fake.payment.processor.config;

import com.fake.payment.common.Topics;
import com.fake.payment.processor.model.Rules;
import com.fake.payment.processor.rules.ExemptionPolicy;
import org.apache.flink.api.java.utils.ParameterTool;

import java.io.Serializable;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.Locale;

/**
 * All tunables in one place, resolved from (in order) command-line arguments, environment
 * variables, then defaults.
 *
 * <p>Nothing here is hardcoded in the job graph — in particular the database password, which
 * has no default at all: a job that will not start without a credential is better than one
 * that ships the credential in the jar.
 */
public final class JobConfig implements Serializable {

    private static final long serialVersionUID = 1L;

    private final String kafkaBootstrapServers;
    private final String paymentsTopic;
    private final String deadLetterTopic;
    private final String alertsTopic;
    private final boolean publishAlertsToKafka;
    private final String consumerGroupId;

    private final String jdbcUrl;
    private final String jdbcUsername;
    private final String jdbcPassword;
    private final int jdbcBatchSize;
    private final long jdbcBatchIntervalMs;
    private final int jdbcMaxRetries;

    private final BigDecimal amountThresholdBaseCurrency;
    private final int velocityMaxTransactions;
    private final Duration velocityWindow;
    private final Duration velocitySlide;
    private final int ipFanoutMaxAccounts;
    private final Duration ipFanoutWindow;
    private final Duration ipFanoutSlide;
    private final ExemptionPolicy exemptions;

    // --- ML risk scoring ----------------------------------------------------
    private final boolean mlEnabled;
    private final String mlModel;
    private final String mlModelFile;
    private final double mlAlertThreshold;
    private final long mlWarmupPayments;
    private final double mlEwmaAlpha;
    private final int mlIpCap;
    private final int mlCurrencyCap;
    private final Duration mlStateTtl;
    private final Duration mlSuppression;

    // --- disposition capture (the label loop) -------------------------------
    private final boolean dispositionCaptureEnabled;
    private final String dispositionsTopic;

    private final Duration maxOutOfOrderness;
    private final Duration allowedLateness;
    private final Duration alertStateTtl;

    private final long checkpointIntervalMs;
    private final String checkpointDir;
    private final int parallelism;

    private JobConfig(ParameterTool p) {
        this.kafkaBootstrapServers = str(p, "kafka.bootstrap-servers", "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        this.paymentsTopic = str(p, "kafka.payments-topic", "KAFKA_PAYMENTS_TOPIC", Topics.PAYMENTS);
        this.deadLetterTopic = str(p, "kafka.dlq-topic", "KAFKA_DLQ_TOPIC", Topics.PAYMENTS_DLQ);
        this.alertsTopic = str(p, "kafka.alerts-topic", "KAFKA_ALERTS_TOPIC", Topics.FRAUD_ALERTS);
        // Postgres is the system of record; the topic is how anything else (paging, case
        // management, an analyst UI) gets told without polling the database.
        this.publishAlertsToKafka = bool(p, "alerts.publish-to-kafka", "ALERTS_PUBLISH_TO_KAFKA", true);
        this.consumerGroupId = str(p, "kafka.group-id", "KAFKA_GROUP_ID", "fraud-detector-group");

        this.jdbcUrl = str(p, "jdbc.url", "JDBC_URL", "jdbc:postgresql://localhost:5432/fraud_db");
        this.jdbcUsername = str(p, "jdbc.username", "DB_USERNAME", "fraud_user");
        this.jdbcPassword = required(p, "jdbc.password", "DB_PASSWORD");
        this.jdbcBatchSize = integer(p, "jdbc.batch-size", "JDBC_BATCH_SIZE", 200);
        this.jdbcBatchIntervalMs = longValue(p, "jdbc.batch-interval-ms", "JDBC_BATCH_INTERVAL_MS", 200L);
        this.jdbcMaxRetries = integer(p, "jdbc.max-retries", "JDBC_MAX_RETRIES", 3);

        this.amountThresholdBaseCurrency =
                new BigDecimal(str(p, "rule.amount.threshold", "RULE_AMOUNT_THRESHOLD", "10000"));
        this.velocityMaxTransactions = integer(p, "rule.velocity.max-transactions", "RULE_VELOCITY_MAX", 5);
        this.velocityWindow = seconds(p, "rule.velocity.window-seconds", "RULE_VELOCITY_WINDOW_SECONDS", 60);
        this.velocitySlide = seconds(p, "rule.velocity.slide-seconds", "RULE_VELOCITY_SLIDE_SECONDS", 10);
        this.ipFanoutMaxAccounts = integer(p, "rule.ip-fanout.max-accounts", "RULE_IP_FANOUT_MAX", 3);
        this.ipFanoutWindow = seconds(p, "rule.ip-fanout.window-seconds", "RULE_IP_FANOUT_WINDOW_SECONDS", 300);
        this.ipFanoutSlide = seconds(p, "rule.ip-fanout.slide-seconds", "RULE_IP_FANOUT_SLIDE_SECONDS", 60);

        this.exemptions = ExemptionPolicy.builder()
                .exempt(ExemptionPolicy.ALL_RULES, Rules.SUBJECT_ACCOUNT,
                        str(p, "rules.exempt.accounts", "EXEMPT_ACCOUNTS", ""))
                .exempt(ExemptionPolicy.ALL_RULES, Rules.SUBJECT_IP,
                        str(p, "rules.exempt.ips", "EXEMPT_IPS", ""))
                .exempt(Rules.AMOUNT_THRESHOLD, Rules.SUBJECT_ACCOUNT,
                        str(p, "rules.exempt.amount.accounts", "EXEMPT_AMOUNT_ACCOUNTS", ""))
                .exempt(Rules.ACCOUNT_VELOCITY, Rules.SUBJECT_ACCOUNT,
                        str(p, "rules.exempt.velocity.accounts", "EXEMPT_VELOCITY_ACCOUNTS", ""))
                .exempt(Rules.IP_ACCOUNT_FANOUT, Rules.SUBJECT_IP,
                        str(p, "rules.exempt.ip-fanout.ips", "EXEMPT_IP_FANOUT_IPS", ""))
                .build();

        this.mlEnabled = bool(p, "ml.enabled", "ML_ENABLED", true);
        // "unsupervised" ships today with no labels; "logistic" loads a trained model file once
        // the disposition loop has produced labels. Falls back to unsupervised if a logistic
        // model is selected but no readable file is given (see RiskScorers).
        this.mlModel = str(p, "ml.model", "ML_MODEL", "unsupervised").trim().toLowerCase(Locale.ROOT);
        this.mlModelFile = str(p, "ml.model-file", "ML_MODEL_FILE", "");
        this.mlAlertThreshold = dbl(p, "ml.alert-threshold", "ML_ALERT_THRESHOLD", 0.5);
        this.mlWarmupPayments = longValue(p, "ml.warmup-payments", "ML_WARMUP_PAYMENTS", 5L);
        this.mlEwmaAlpha = dbl(p, "ml.ewma-alpha", "ML_EWMA_ALPHA", 0.2);
        this.mlIpCap = integer(p, "ml.ip-cap", "ML_IP_CAP", 128);
        this.mlCurrencyCap = integer(p, "ml.currency-cap", "ML_CURRENCY_CAP", 8);
        this.mlStateTtl = seconds(p, "ml.state-ttl-seconds", "ML_STATE_TTL_SECONDS", 2_592_000L); // 30 days
        this.mlSuppression = seconds(p, "ml.suppression-seconds", "ML_SUPPRESSION_SECONDS", 300L);

        this.dispositionCaptureEnabled = bool(p, "disposition.capture-enabled", "DISPOSITION_CAPTURE_ENABLED", true);
        this.dispositionsTopic = str(p, "kafka.dispositions-topic", "KAFKA_DISPOSITIONS_TOPIC", Topics.ALERT_DISPOSITIONS);

        this.maxOutOfOrderness = seconds(p, "time.max-out-of-orderness-seconds", "MAX_OUT_OF_ORDERNESS_SECONDS", 5);
        this.allowedLateness = seconds(p, "time.allowed-lateness-seconds", "ALLOWED_LATENESS_SECONDS", 30);
        // How long the deduplicator remembers a subject. The per-alert suppression interval is
        // set by each rule; this only bounds how long the bookkeeping survives.
        this.alertStateTtl = seconds(p, "alerts.state-ttl-seconds", "ALERT_STATE_TTL_SECONDS", 3_600);

        this.checkpointIntervalMs = longValue(p, "checkpoint.interval-ms", "CHECKPOINT_INTERVAL_MS", 10_000L);
        this.checkpointDir = str(p, "checkpoint.dir", "CHECKPOINT_DIR", "file:///tmp/flink-checkpoints");
        this.parallelism = integer(p, "parallelism", "PARALLELISM", 2);

        validate();
    }

    public static JobConfig from(String[] args) {
        return new JobConfig(ParameterTool.fromArgs(args));
    }

    /** For tests, which supply values directly rather than through argv. */
    public static JobConfig from(ParameterTool parameters) {
        return new JobConfig(parameters);
    }

    private void validate() {
        if (velocitySlide.compareTo(velocityWindow) > 0) {
            throw new IllegalArgumentException("velocity slide must not exceed the window length");
        }
        if (ipFanoutSlide.compareTo(ipFanoutWindow) > 0) {
            throw new IllegalArgumentException("ip-fanout slide must not exceed the window length");
        }
        if (velocityMaxTransactions < 1 || ipFanoutMaxAccounts < 1) {
            throw new IllegalArgumentException("rule thresholds must be at least 1");
        }
        if (amountThresholdBaseCurrency.signum() <= 0) {
            throw new IllegalArgumentException("amount threshold must be positive");
        }
        if (parallelism < 1) {
            throw new IllegalArgumentException("parallelism must be at least 1");
        }
        if (mlAlertThreshold <= 0.0 || mlAlertThreshold > 1.0) {
            throw new IllegalArgumentException("ml.alert-threshold must be in (0, 1]");
        }
        if (mlEwmaAlpha <= 0.0 || mlEwmaAlpha > 1.0) {
            throw new IllegalArgumentException("ml.ewma-alpha must be in (0, 1]");
        }
        if (mlWarmupPayments < 1) {
            throw new IllegalArgumentException("ml.warmup-payments must be at least 1");
        }
        if (mlEnabled && "logistic".equals(mlModel) && mlModelFile.isBlank()) {
            throw new IllegalArgumentException(
                    "ml.model=logistic requires ml.model-file (ML_MODEL_FILE); train one via the "
                            + "training_examples view, or use ml.model=unsupervised");
        }
    }

    // --- resolution helpers --------------------------------------------------

    private static String str(ParameterTool p, String key, String envVar, String defaultValue) {
        if (p.has(key)) {
            return p.get(key);
        }
        String fromEnv = System.getenv(envVar);
        return (fromEnv == null || fromEnv.isBlank()) ? defaultValue : fromEnv;
    }

    private static String required(ParameterTool p, String key, String envVar) {
        String value = str(p, key, envVar, null);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException(
                    "Missing required configuration: pass --" + key + " or set " + envVar);
        }
        return value;
    }

    private static boolean bool(ParameterTool p, String key, String envVar, boolean defaultValue) {
        return Boolean.parseBoolean(str(p, key, envVar, Boolean.toString(defaultValue)).trim());
    }

    private static int integer(ParameterTool p, String key, String envVar, int defaultValue) {
        return Integer.parseInt(str(p, key, envVar, Integer.toString(defaultValue)).trim());
    }

    private static double dbl(ParameterTool p, String key, String envVar, double defaultValue) {
        return Double.parseDouble(str(p, key, envVar, Double.toString(defaultValue)).trim());
    }

    private static long longValue(ParameterTool p, String key, String envVar, long defaultValue) {
        return Long.parseLong(str(p, key, envVar, Long.toString(defaultValue)).trim());
    }

    private static Duration seconds(ParameterTool p, String key, String envVar, long defaultSeconds) {
        return Duration.ofSeconds(longValue(p, key, envVar, defaultSeconds));
    }

    // --- accessors -----------------------------------------------------------

    public String kafkaBootstrapServers() {
        return kafkaBootstrapServers;
    }

    public String paymentsTopic() {
        return paymentsTopic;
    }

    public String deadLetterTopic() {
        return deadLetterTopic;
    }

    public String alertsTopic() {
        return alertsTopic;
    }

    public boolean publishAlertsToKafka() {
        return publishAlertsToKafka;
    }

    public String consumerGroupId() {
        return consumerGroupId;
    }

    public String jdbcUrl() {
        return jdbcUrl;
    }

    public String jdbcUsername() {
        return jdbcUsername;
    }

    public String jdbcPassword() {
        return jdbcPassword;
    }

    public int jdbcBatchSize() {
        return jdbcBatchSize;
    }

    public long jdbcBatchIntervalMs() {
        return jdbcBatchIntervalMs;
    }

    public int jdbcMaxRetries() {
        return jdbcMaxRetries;
    }

    public BigDecimal amountThresholdBaseCurrency() {
        return amountThresholdBaseCurrency;
    }

    public int velocityMaxTransactions() {
        return velocityMaxTransactions;
    }

    public Duration velocityWindow() {
        return velocityWindow;
    }

    public Duration velocitySlide() {
        return velocitySlide;
    }

    public int ipFanoutMaxAccounts() {
        return ipFanoutMaxAccounts;
    }

    public Duration ipFanoutWindow() {
        return ipFanoutWindow;
    }

    public Duration ipFanoutSlide() {
        return ipFanoutSlide;
    }

    public ExemptionPolicy exemptions() {
        return exemptions;
    }

    public boolean mlEnabled() {
        return mlEnabled;
    }

    public String mlModel() {
        return mlModel;
    }

    public String mlModelFile() {
        return mlModelFile;
    }

    public double mlAlertThreshold() {
        return mlAlertThreshold;
    }

    public long mlWarmupPayments() {
        return mlWarmupPayments;
    }

    public double mlEwmaAlpha() {
        return mlEwmaAlpha;
    }

    public int mlIpCap() {
        return mlIpCap;
    }

    public int mlCurrencyCap() {
        return mlCurrencyCap;
    }

    public Duration mlStateTtl() {
        return mlStateTtl;
    }

    public Duration mlSuppression() {
        return mlSuppression;
    }

    public boolean dispositionCaptureEnabled() {
        return dispositionCaptureEnabled;
    }

    public String dispositionsTopic() {
        return dispositionsTopic;
    }

    public Duration maxOutOfOrderness() {
        return maxOutOfOrderness;
    }

    public Duration allowedLateness() {
        return allowedLateness;
    }

    public Duration alertStateTtl() {
        return alertStateTtl;
    }

    public long checkpointIntervalMs() {
        return checkpointIntervalMs;
    }

    public String checkpointDir() {
        return checkpointDir;
    }

    public int parallelism() {
        return parallelism;
    }

    private String mlDescription() {
        if (!mlEnabled) {
            return "disabled";
        }
        String model = "logistic".equals(mlModel) ? "logistic(" + mlModelFile + ")" : "unsupervised";
        return String.format(Locale.ROOT, "%s@%.2f warmup=%d alpha=%.2f", model, mlAlertThreshold,
                mlWarmupPayments, mlEwmaAlpha);
    }

    /** Never includes the password — this string reaches logs and the Flink UI. */
    @Override
    public String toString() {
        return String.format(Locale.ROOT,
                "JobConfig{kafka=%s, topic=%s, dlq=%s, alerts=%s(publish=%s), group=%s, jdbcUrl=%s, jdbcUser=%s, "
                        + "amountThreshold=%s, velocity=%d/%ds slide %ds, ipFanout=%d/%ds slide %ds, "
                        + "outOfOrderness=%ds, lateness=%ds, alertStateTtl=%ds, checkpointMs=%d, parallelism=%d, "
                        + "ml=%s, dispositionCapture=%s, exemptions=%s}",
                kafkaBootstrapServers, paymentsTopic, deadLetterTopic, alertsTopic, publishAlertsToKafka,
                consumerGroupId, jdbcUrl, jdbcUsername,
                amountThresholdBaseCurrency,
                velocityMaxTransactions, velocityWindow.toSeconds(), velocitySlide.toSeconds(),
                ipFanoutMaxAccounts, ipFanoutWindow.toSeconds(), ipFanoutSlide.toSeconds(),
                maxOutOfOrderness.toSeconds(), allowedLateness.toSeconds(), alertStateTtl.toSeconds(),
                checkpointIntervalMs, parallelism,
                mlDescription(), dispositionCaptureEnabled, exemptions);
    }
}
