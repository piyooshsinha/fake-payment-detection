package com.fake.payment.processor;

import com.fake.payment.common.CurrencyConverter;
import com.fake.payment.processor.config.JobConfig;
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
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * End-to-end run of the detection graph on a local Flink cluster: real windows, real
 * watermarks, real state — everything except Kafka and Postgres.
 */
class FraudDetectionPipelineTest {

    /** Aligned to a minute boundary so sliding-window edges are easy to reason about. */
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

    private static JobConfig config() {
        Map<String, String> params = new HashMap<>();
        params.put("jdbc.password", "unused-in-this-test");
        // These tests assert exact rule-alert counts; the ML branch has its own test
        // (MlRiskPipelineTest), so keep it out of the way here.
        params.put("ml.enabled", "false");
        params.put("rule.amount.threshold", "10000");
        params.put("rule.velocity.max-transactions", "5");
        params.put("rule.velocity.window-seconds", "60");
        params.put("rule.velocity.slide-seconds", "10");
        params.put("rule.ip-fanout.max-accounts", "3");
        params.put("rule.ip-fanout.window-seconds", "300");
        params.put("rule.ip-fanout.slide-seconds", "60");
        return JobConfig.from(ParameterTool.fromMap(params));
    }

    private static String payment(String txnId, String accountId, String amount, String currency,
                                  String ip, long timestamp) {
        return String.format(
                "{\"transactionId\":\"%s\",\"accountId\":\"%s\",\"amount\":%s,\"currency\":\"%s\","
                        + "\"ipAddress\":\"%s\",\"timestamp\":%d}",
                txnId, accountId, amount, currency, ip, timestamp);
    }

    private List<FraudAlert> runPipeline(String... records) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        DataStream<String> source = env.fromElements(records);
        FraudDetectionJob.detect(source, config(), CurrencyConverter.withDefaultRates(), null)
                .addSink(new CollectSink());

        env.execute("pipeline-test");
        synchronized (COLLECTED) {
            return List.copyOf(COLLECTED);
        }
    }

    private static Map<String, List<FraudAlert>> byRule(List<FraudAlert> alerts) {
        return alerts.stream().collect(Collectors.groupingBy(FraudAlert::getRuleId));
    }

    @Test
    void flagsALargePaymentAndLeavesASmallOneAlone() throws Exception {
        List<FraudAlert> alerts = runPipeline(
                payment("t1", "user123", "150.00", "USD", "192.168.1.1", BASE),
                payment("t2", "user456", "25000.00", "USD", "192.168.1.2", BASE + 1_000));

        assertEquals(1, alerts.size());
        assertEquals(Rules.AMOUNT_THRESHOLD, alerts.get(0).getRuleId());
        assertEquals("t2", alerts.get(0).getTransactionId());
    }

    @Test
    void doesNotFlagAYenPaymentThatOnlyLooksLarge() throws Exception {
        assertEquals(List.of(), runPipeline(
                payment("t1", "user999", "10001", "JPY", "192.168.1.9", BASE)));
    }

    @Test
    void flagsAVelocityBurstExactlyOnce() throws Exception {
        String[] burst = new String[6];
        for (int i = 0; i < burst.length; i++) {
            burst[i] = payment("v" + i, "user789", "50.00", "USD", "192.168.1.3", BASE + i * 1_000L);
        }

        List<FraudAlert> alerts = runPipeline(burst);
        assertEquals(1, alerts.size(), "overlapping windows must not page six times: " + alerts);
        assertEquals(Rules.ACCOUNT_VELOCITY, alerts.get(0).getRuleId());
        assertEquals("user789", alerts.get(0).getAccountId());
        assertEquals(6.0, alerts.get(0).getTriggerValue());
    }

    @Test
    void doesNotFlagVelocityAtTheThreshold() throws Exception {
        String[] atThreshold = new String[5];
        for (int i = 0; i < atThreshold.length; i++) {
            atThreshold[i] = payment("v" + i, "user789", "50.00", "USD", "192.168.1.3", BASE + i * 1_000L);
        }
        assertEquals(List.of(), runPipeline(atThreshold));
    }

    @Test
    void catchesABurstThatStraddlesAWindowBoundary() throws Exception {
        // The bug tumbling windows had: three payments just before the minute boundary and
        // three just after are six payments in six seconds that a tumbling window splits in
        // half and never flags.
        long boundary = BASE + 60_000;
        List<FraudAlert> alerts = runPipeline(
                payment("s1", "userX", "50", "USD", "10.0.0.1", boundary - 3_000),
                payment("s2", "userX", "50", "USD", "10.0.0.1", boundary - 2_000),
                payment("s3", "userX", "50", "USD", "10.0.0.1", boundary - 1_000),
                payment("s4", "userX", "50", "USD", "10.0.0.1", boundary + 1_000),
                payment("s5", "userX", "50", "USD", "10.0.0.1", boundary + 2_000),
                payment("s6", "userX", "50", "USD", "10.0.0.1", boundary + 3_000));

        assertEquals(1, alerts.size(), "a burst spanning the boundary must still be caught");
        assertEquals(Rules.ACCOUNT_VELOCITY, alerts.get(0).getRuleId());
    }

    @Test
    void flagsManyAccountsPayingFromOneAddress() throws Exception {
        List<FraudAlert> alerts = runPipeline(
                payment("f1", "acctA", "20", "USD", "10.0.0.7", BASE),
                payment("f2", "acctB", "20", "USD", "10.0.0.7", BASE + 1_000),
                payment("f3", "acctC", "20", "USD", "10.0.0.7", BASE + 2_000),
                payment("f4", "acctD", "20", "USD", "10.0.0.7", BASE + 3_000));

        assertEquals(1, alerts.size(), "expected exactly one IP fan-out alert: " + alerts);
        FraudAlert alert = alerts.get(0);
        assertEquals(Rules.IP_ACCOUNT_FANOUT, alert.getRuleId());
        assertEquals(Rules.SUBJECT_IP, alert.getSubjectType());
        assertEquals("10.0.0.7", alert.getSubjectId());
        assertEquals(4.0, alert.getTriggerValue());
        assertTrue(alert.getDetailsJson().contains("acctA"), alert.getDetailsJson());
    }

    @Test
    void doesNotFlagOneAccountPayingRepeatedlyFromItsOwnAddress() throws Exception {
        List<FraudAlert> alerts = runPipeline(
                payment("f1", "acctA", "20", "USD", "10.0.0.8", BASE),
                payment("f2", "acctA", "20", "USD", "10.0.0.8", BASE + 1_000),
                payment("f3", "acctA", "20", "USD", "10.0.0.8", BASE + 2_000),
                payment("f4", "acctA", "20", "USD", "10.0.0.8", BASE + 3_000));
        assertEquals(List.of(), byRule(alerts).getOrDefault(Rules.IP_ACCOUNT_FANOUT, List.of()));
    }

    @Test
    void malformedRecordsDoNotStopDetection() throws Exception {
        List<FraudAlert> alerts = runPipeline(
                "{{{ not json",
                payment("t2", "user456", "25000.00", "USD", "192.168.1.2", BASE + 1_000),
                "");

        assertEquals(1, alerts.size(), "a bad record must not take the pipeline down with it");
        assertEquals("t2", alerts.get(0).getTransactionId());
    }

    @Test
    void everyAlertCarriesAnIdempotencyKey() throws Exception {
        List<FraudAlert> alerts = runPipeline(
                payment("t2", "user456", "25000.00", "USD", "192.168.1.2", BASE + 1_000));
        assertTrue(alerts.get(0).getAlertKey() != null && !alerts.get(0).getAlertKey().isBlank());
    }

    @Test
    void mixedTrafficProducesOneAlertPerIncident() throws Exception {
        List<String> records = new ArrayList<>();
        records.add(payment("t1", "user123", "150.00", "USD", "192.168.1.1", BASE));
        records.add(payment("t2", "user456", "25000.00", "USD", "192.168.1.2", BASE + 1_000));
        records.add(payment("t3", "user999", "10001", "JPY", "192.168.1.9", BASE + 1_500));
        for (int i = 0; i < 6; i++) {
            records.add(payment("v" + i, "user789", "50.00", "USD", "192.168.1.3", BASE + 2_000 + i * 500L));
        }
        for (int i = 0; i < 4; i++) {
            records.add(payment("f" + i, "acct" + i, "20", "USD", "10.0.0.7", BASE + 10_000 + i * 500L));
        }

        Map<String, List<FraudAlert>> alerts = byRule(runPipeline(records.toArray(new String[0])));

        assertEquals(1, alerts.getOrDefault(Rules.AMOUNT_THRESHOLD, List.of()).size(), alerts.toString());
        assertEquals(1, alerts.getOrDefault(Rules.ACCOUNT_VELOCITY, List.of()).size(), alerts.toString());
        assertEquals(1, alerts.getOrDefault(Rules.IP_ACCOUNT_FANOUT, List.of()).size(), alerts.toString());
    }
}
