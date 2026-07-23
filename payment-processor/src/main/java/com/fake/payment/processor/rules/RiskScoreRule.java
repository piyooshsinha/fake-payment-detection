package com.fake.payment.processor.rules;

import com.fake.payment.common.Payment;
import com.fake.payment.processor.ml.RiskFeatures;
import com.fake.payment.processor.ml.RiskScore;
import com.fake.payment.processor.ml.RiskScorer;
import com.fake.payment.processor.ml.ScoredPayment;
import com.fake.payment.processor.model.FraudAlert;
import com.fake.payment.processor.model.Rules;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;
import java.util.Map;

/**
 * Emits an alert when the model's risk score for a payment crosses the alert threshold.
 *
 * <p>Stateless: all the memory lives upstream in {@link com.fake.payment.processor.ml.FeatureExtractionFunction},
 * so the scorer can be swapped — unsupervised today, a trained model tomorrow — without
 * touching any state logic.
 *
 * <p>The emitted alert carries the full feature vector, the model id, and the top contributing
 * features. The features are not just for the analyst: they are exactly what the training join
 * reads back to build a labeled example once someone dispositions this alert. This is the point
 * where a live score becomes future training data.
 */
public class RiskScoreRule extends ProcessFunction<ScoredPayment, FraudAlert> {

    private static final long serialVersionUID = 1L;

    private final RiskScorer scorer;
    private final double alertThreshold;
    private final ExemptionPolicy exemptions;
    private final long suppressionMillis;

    private transient ObjectMapper mapper;

    public RiskScoreRule(RiskScorer scorer, double alertThreshold, ExemptionPolicy exemptions,
                         Duration suppression) {
        this.scorer = scorer;
        this.alertThreshold = alertThreshold;
        this.exemptions = exemptions;
        this.suppressionMillis = suppression.toMillis();
    }

    @Override
    public void open(Configuration parameters) {
        mapper = new ObjectMapper();
    }

    @Override
    public void processElement(ScoredPayment scored, Context ctx, Collector<FraudAlert> out) {
        Payment payment = scored.payment();
        if (exemptions.isExempt(Rules.ML_RISK_SCORE, Rules.SUBJECT_ACCOUNT, payment.getAccountId())) {
            return;
        }

        RiskFeatures features = scored.features();
        RiskScore risk = scorer.score(features);
        if (risk.score() < alertThreshold) {
            return;
        }

        ObjectNode details = mapper.createObjectNode();
        details.put("model", scorer.modelId());
        details.put("score", risk.score());
        details.put("threshold", alertThreshold);
        // The exact feature vector, so the training join can read it back verbatim.
        details.set("features", features.toJson(mapper));
        ObjectNode contributions = mapper.createObjectNode();
        risk.contributions().forEach(contributions::put);
        details.set("contributions", contributions);

        out.collect(FraudAlert.builder()
                // One score per payment; replaying the same payment cannot duplicate the alert.
                .alertKey(Rules.ML_RISK_SCORE + ":" + payment.getTransactionId())
                .ruleId(Rules.ML_RISK_SCORE)
                .subjectType(Rules.SUBJECT_ACCOUNT)
                .subjectId(payment.getAccountId())
                .accountId(payment.getAccountId())
                .transactionId(payment.getTransactionId())
                .reason(reason(risk))
                .triggerValue(risk.score())
                .triggerUnit(Rules.UNIT_RISK_SCORE)
                .detailsJson(details.toString())
                .eventTimeMillis(payment.getTimestamp())
                .detectedAtMillis(ctx.timerService().currentProcessingTime())
                // An account under attack scores high on many payments in a row; those are one
                // incident, so suppress repeats rather than page per payment.
                .suppressionMillis(suppressionMillis)
                .build());
    }

    private String reason(RiskScore risk) {
        StringBuilder sb = new StringBuilder(
                String.format("Risk score %.2f from %s", risk.score(), scorer.modelId()));
        var top = risk.topContributions(2);
        if (!top.isEmpty()) {
            sb.append(" driven by ");
            for (int i = 0; i < top.size(); i++) {
                Map.Entry<String, Double> c = top.get(i);
                if (c.getValue() <= 0) {
                    continue;
                }
                if (i > 0) {
                    sb.append(", ");
                }
                sb.append(c.getKey());
            }
        }
        return sb.toString();
    }
}
