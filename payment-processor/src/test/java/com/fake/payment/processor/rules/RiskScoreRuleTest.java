package com.fake.payment.processor.rules;

import com.fake.payment.common.Payment;
import com.fake.payment.processor.ml.RiskFeatures;
import com.fake.payment.processor.ml.RiskScore;
import com.fake.payment.processor.ml.RiskScorer;
import com.fake.payment.processor.ml.ScoredPayment;
import com.fake.payment.processor.model.FraudAlert;
import com.fake.payment.processor.model.Rules;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class RiskScoreRuleTest {

    private static final double THRESHOLD = 0.5;

    /** A scorer that returns a fixed score, so the rule's threshold logic is what's under test. */
    private static RiskScorer fixedScorer(double score) {
        return new RiskScorer() {
            @Override
            public RiskScore score(RiskFeatures features) {
                return new RiskScore(score, Map.of("amountZScore", 3.0, "newIp", 1.0));
            }

            @Override
            public String modelId() {
                return "test-scorer-v1";
            }
        };
    }

    private static ScoredPayment scored(String account) {
        Payment payment = new Payment("txn-1", account, new BigDecimal("500.00"), "USD", "1.1.1.1", 1000L, "client");
        RiskFeatures features = new RiskFeatures(3.0, 1.0, 1.0, 1.0, 0.0, 100, true, 500.0);
        return new ScoredPayment(payment, features);
    }

    private List<FraudAlert> run(RiskScorer scorer, ExemptionPolicy exemptions, ScoredPayment... inputs)
            throws Exception {
        RiskScoreRule rule = new RiskScoreRule(scorer, THRESHOLD, exemptions, Duration.ofMinutes(5));
        try (OneInputStreamOperatorTestHarness<ScoredPayment, FraudAlert> h =
                     ProcessFunctionTestHarnesses.forProcessFunction(rule)) {
            for (ScoredPayment s : inputs) {
                h.processElement(s, s.payment().getTimestamp());
            }
            return h.extractOutputValues();
        }
    }

    @Test
    void emitsAnAlertWhenTheScoreCrossesTheThreshold() throws Exception {
        List<FraudAlert> alerts = run(fixedScorer(0.9), ExemptionPolicy.none(), scored("acct-1"));
        assertEquals(1, alerts.size());
        FraudAlert alert = alerts.get(0);
        assertEquals(Rules.ML_RISK_SCORE, alert.getRuleId());
        assertEquals(Rules.SUBJECT_ACCOUNT, alert.getSubjectType());
        assertEquals("acct-1", alert.getAccountId());
        assertEquals("txn-1", alert.getTransactionId());
        assertEquals(0.9, alert.getTriggerValue(), 1e-9);
        assertEquals(Rules.UNIT_RISK_SCORE, alert.getTriggerUnit());
    }

    @Test
    void staysSilentBelowTheThreshold() throws Exception {
        assertEquals(List.of(), run(fixedScorer(0.3), ExemptionPolicy.none(), scored("acct-1")));
    }

    @Test
    void firesExactlyAtTheThreshold() throws Exception {
        assertEquals(1, run(fixedScorer(0.5), ExemptionPolicy.none(), scored("acct-1")).size());
    }

    @Test
    void skipsAnExemptedAccount() throws Exception {
        ExemptionPolicy policy = ExemptionPolicy.builder()
                .exempt(Rules.ML_RISK_SCORE, Rules.SUBJECT_ACCOUNT, "acct-1")
                .build();
        assertEquals(List.of(), run(fixedScorer(0.99), policy, scored("acct-1")));
    }

    @Test
    void recordsTheModelFeaturesAndContributionsForTraining() throws Exception {
        FraudAlert alert = run(fixedScorer(0.9), ExemptionPolicy.none(), scored("acct-1")).get(0);
        String details = alert.getDetailsJson();
        // The stored feature vector is what the training join reads back.
        assertTrue(details.contains("\"features\""), details);
        assertTrue(details.contains("amountZScore"), details);
        assertTrue(details.contains("test-scorer-v1"), details);
        assertTrue(details.contains("\"contributions\""), details);
    }

    @Test
    void carriesSuppressionSoAnAccountUnderAttackPagesOnce() throws Exception {
        FraudAlert alert = run(fixedScorer(0.9), ExemptionPolicy.none(), scored("acct-1")).get(0);
        assertTrue(alert.getSuppressionMillis() > 0, "repeated high scores are one incident");
    }

    @Test
    void alertKeyIsStablePerTransactionSoReplaysDeduplicate() throws Exception {
        FraudAlert first = run(fixedScorer(0.9), ExemptionPolicy.none(), scored("acct-1")).get(0);
        FraudAlert replay = run(fixedScorer(0.9), ExemptionPolicy.none(), scored("acct-1")).get(0);
        assertEquals(first.getAlertKey(), replay.getAlertKey());
    }
}
