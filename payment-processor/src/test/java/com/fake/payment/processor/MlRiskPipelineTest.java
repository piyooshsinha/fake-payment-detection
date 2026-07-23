package com.fake.payment.processor;

import com.fake.payment.common.CurrencyConverter;
import com.fake.payment.processor.model.FraudAlert;
import com.fake.payment.processor.model.Rules;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Runs the ML branch end to end on a local Flink cluster: real per-account state built online,
 * real scoring, real alert emission. The three hand-written rules are turned off by pushing
 * their thresholds out of reach, so any alert here came from the model.
 */
class MlRiskPipelineTest {

    private static final long BASE = 600_000L;

    private static final List<FraudAlert> COLLECTED = new ArrayList<>();

    private static final class CollectSink implements SinkFunction<FraudAlert> {
        private static final long serialVersionUID = 1L;

        @Override
        public void invoke(FraudAlert value, Context context) {
            synchronized (COLLECTED) {
                COLLECTED.add(value);
            }
        }
    }

    @BeforeEach
    void reset() {
        synchronized (COLLECTED) {
            COLLECTED.clear();
        }
    }

    private static JobConfigWrapper config() {
        Map<String, String> params = new HashMap<>();
        params.put("jdbc.password", "unused");
        params.put("ml.enabled", "true");
        params.put("ml.warmup-payments", "3");
        params.put("ml.alert-threshold", "0.5");
        // Rules pushed out of reach so only the model can fire.
        params.put("rule.amount.threshold", "100000000");
        params.put("rule.velocity.max-transactions", "1000");
        params.put("rule.ip-fanout.max-accounts", "100000");
        params.put("disposition.capture-enabled", "false");
        return new JobConfigWrapper(com.fake.payment.processor.config.JobConfig.from(ParameterTool.fromMap(params)));
    }

    /** Thin holder so the test reads naturally without importing the config package everywhere. */
    private record JobConfigWrapper(com.fake.payment.processor.config.JobConfig config) {
    }

    private static String payment(String txnId, String account, String amount, String currency,
                                  String ip, long ts) {
        return String.format(
                "{\"transactionId\":\"%s\",\"accountId\":\"%s\",\"amount\":%s,\"currency\":\"%s\","
                        + "\"ipAddress\":\"%s\",\"timestamp\":%d}",
                txnId, account, amount, currency, ip, ts);
    }

    private List<FraudAlert> runPipeline(String... records) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        DataStream<String> source = env.fromElements(records);
        FraudDetectionJob.detect(source, config().config(), CurrencyConverter.withDefaultRates(), null)
                .addSink(new CollectSink());

        env.execute("ml-pipeline-test");
        synchronized (COLLECTED) {
            return List.copyOf(COLLECTED);
        }
    }

    @Test
    void flagsAnAccountThatDivergesFromItsOwnBaseline() throws Exception {
        List<FraudAlert> alerts = runPipeline(
                payment("a1", "acct-A", "90", "USD", "1.1.1.1", BASE),
                payment("a2", "acct-A", "110", "USD", "1.1.1.1", BASE + 1_000),
                payment("a3", "acct-A", "100", "USD", "1.1.1.1", BASE + 2_000),
                // Two orders of magnitude above this account's norm, but well under the amount
                // rule's threshold: only the model can catch this.
                payment("a4", "acct-A", "9000", "USD", "1.1.1.1", BASE + 3_000));

        assertEquals(1, alerts.size(), "expected one ML alert: " + alerts);
        FraudAlert alert = alerts.get(0);
        assertEquals(Rules.ML_RISK_SCORE, alert.getRuleId());
        assertEquals("acct-A", alert.getAccountId());
        assertEquals("a4", alert.getTransactionId());
        assertTrue(alert.getTriggerValue() >= 0.5, "score should clear the threshold");
        assertTrue(alert.getDetailsJson().contains("unsupervised-anomaly-v1"), alert.getDetailsJson());
    }

    @Test
    void doesNotFlagAnAccountBehavingNormally() throws Exception {
        List<FraudAlert> alerts = runPipeline(
                payment("n1", "acct-N", "100", "USD", "1.1.1.1", BASE),
                payment("n2", "acct-N", "105", "USD", "1.1.1.1", BASE + 1_000),
                payment("n3", "acct-N", "95", "USD", "1.1.1.1", BASE + 2_000),
                payment("n4", "acct-N", "102", "USD", "1.1.1.1", BASE + 3_000),
                payment("n5", "acct-N", "98", "USD", "1.1.1.1", BASE + 4_000));
        assertEquals(List.of(), alerts);
    }

    @Test
    void doesNotFlagBeforeAnAccountHasWarmedUp() throws Exception {
        // A wildly anomalous first payment cannot be judged — there is no baseline yet.
        List<FraudAlert> alerts = runPipeline(
                payment("f1", "acct-Fresh", "50000", "USD", "5.5.5.5", BASE));
        assertEquals(List.of(), alerts);
    }

    @Test
    void everyMlAlertCarriesFeaturesForTheTrainingJoin() throws Exception {
        List<FraudAlert> alerts = runPipeline(
                payment("a1", "acct-A", "90", "USD", "1.1.1.1", BASE),
                payment("a2", "acct-A", "110", "USD", "1.1.1.1", BASE + 1_000),
                payment("a3", "acct-A", "100", "USD", "1.1.1.1", BASE + 2_000),
                payment("a4", "acct-A", "9000", "USD", "1.1.1.1", BASE + 3_000));
        assertEquals(1, alerts.size());
        String details = alerts.get(0).getDetailsJson();
        assertTrue(details.contains("\"features\""), details);
        assertTrue(details.contains("amountZScore"), details);
        assertTrue(details.contains("logAmountRatio"), details);
    }
}
