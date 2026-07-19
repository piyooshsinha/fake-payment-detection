package com.fake.payment.processor.alerts;

import com.fake.payment.processor.model.FraudAlert;
import com.fake.payment.processor.model.Rules;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class AlertDeduplicatorTest {

    private static final long WINDOW = Duration.ofMinutes(1).toMillis();

    private KeyedOneInputStreamOperatorTestHarness<String, FraudAlert, FraudAlert> harness() throws Exception {
        return ProcessFunctionTestHarnesses.forKeyedProcessFunction(
                new AlertDeduplicator(Duration.ofHours(1)),
                FraudAlert::suppressionKey,
                Types.STRING);
    }

    private static FraudAlert velocityAlert(String accountId, long eventTime) {
        return FraudAlert.builder()
                .alertKey(Rules.ACCOUNT_VELOCITY + ":" + accountId + ":" + eventTime)
                .ruleId(Rules.ACCOUNT_VELOCITY)
                .subjectType(Rules.SUBJECT_ACCOUNT)
                .subjectId(accountId)
                .accountId(accountId)
                .eventTimeMillis(eventTime)
                .suppressionMillis(WINDOW)
                .build();
    }

    private List<FraudAlert> run(FraudAlert... alerts) throws Exception {
        // forKeyedProcessFunction returns an already-opened harness.
        try (KeyedOneInputStreamOperatorTestHarness<String, FraudAlert, FraudAlert> harness = harness()) {
            for (FraudAlert alert : alerts) {
                harness.processElement(alert, alert.getEventTimeMillis());
            }
            return harness.extractOutputValues();
        }
    }

    @Test
    void emitsTheFirstAlert() throws Exception {
        assertEquals(1, run(velocityAlert("user1", 60_000)).size());
    }

    @Test
    void collapsesOverlappingWindowAlertsForOneIncident() throws Exception {
        // A 60s window sliding every 10s reports the same burst six times over.
        List<FraudAlert> emitted = run(
                velocityAlert("user1", 60_000),
                velocityAlert("user1", 70_000),
                velocityAlert("user1", 80_000),
                velocityAlert("user1", 90_000),
                velocityAlert("user1", 100_000),
                velocityAlert("user1", 110_000));
        assertEquals(1, emitted.size(), "one incident should page an analyst once");
        assertEquals(60_000, emitted.get(0).getEventTimeMillis());
    }

    @Test
    void emitsAgainOnceTheSuppressionIntervalHasPassed() throws Exception {
        List<FraudAlert> emitted = run(
                velocityAlert("user1", 60_000),
                velocityAlert("user1", 90_000),   // suppressed
                velocityAlert("user1", 120_000)); // a genuinely new incident
        assertEquals(2, emitted.size());
        assertEquals(List.of(60_000L, 120_000L),
                emitted.stream().map(FraudAlert::getEventTimeMillis).toList());
    }

    @Test
    void suppressionIsPerAccount() throws Exception {
        List<FraudAlert> emitted = run(velocityAlert("user1", 60_000), velocityAlert("user2", 61_000));
        assertEquals(2, emitted.size(), "one account's alert must not mask another's");
    }

    @Test
    void suppressionIsPerRule() throws Exception {
        FraudAlert velocity = velocityAlert("user1", 60_000);
        FraudAlert ipFanout = FraudAlert.builder()
                .ruleId(Rules.IP_ACCOUNT_FANOUT)
                .subjectType(Rules.SUBJECT_IP)
                .subjectId("user1") // same subject id, different rule
                .eventTimeMillis(61_000)
                .suppressionMillis(WINDOW)
                .build();
        assertEquals(2, run(velocity, ipFanout).size());
    }

    @Test
    void alertsThatOptOutOfSuppressionAlwaysPassThrough() throws Exception {
        FraudAlert first = FraudAlert.builder().ruleId(Rules.AMOUNT_THRESHOLD).subjectId("user1")
                .eventTimeMillis(1_000).suppressionMillis(0).build();
        FraudAlert second = FraudAlert.builder().ruleId(Rules.AMOUNT_THRESHOLD).subjectId("user1")
                .eventTimeMillis(1_001).suppressionMillis(0).build();
        assertEquals(2, run(first, second).size(), "two large payments are two findings");
    }

    @Test
    void anOutOfOrderAlertDoesNotReopenTheSuppressionInterval() throws Exception {
        List<FraudAlert> emitted = run(
                velocityAlert("user1", 120_000),
                velocityAlert("user1", 70_000),   // late, within suppression of nothing newer
                velocityAlert("user1", 130_000)); // still inside the interval started at 120s
        assertEquals(1, emitted.size());
        assertEquals(120_000, emitted.get(0).getEventTimeMillis());
    }
}
