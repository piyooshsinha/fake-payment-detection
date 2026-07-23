package com.fake.payment.processor.ml;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Scores a payment by how far it deviates from its own account's learned baseline, with no
 * labels and no offline training.
 *
 * <p>This is the model that ships today. The unsupervised framing is not a compromise — it is
 * the correct answer to the actual constraint. With no history of confirmed fraud there is
 * nothing to train a classifier on, but "this account has never behaved like this before" is a
 * signal you can compute from the account's own stream, and it catches the account-takeover and
 * dormant-account-reactivation patterns that fixed thresholds miss entirely.
 *
 * <p>The combination is a hand-set logistic over interpretable risk transforms of each feature.
 * Only deviations in the risky direction count: a payment far <em>smaller</em> than usual is
 * not suspicious, so the amount features are one-sided. Below warmup the account has no baseline
 * and the score is zero — flagging a new customer's first payment as anomalous is how a model
 * earns its way to being switched off.
 */
public final class UnsupervisedAnomalyScorer implements RiskScorer {

    private static final long serialVersionUID = 1L;

    public static final String MODEL_ID = "unsupervised-anomaly-v1";

    // Tuned so a normal warm payment sits near 0.03 and a clear multi-signal anomaly clears
    // 0.5 comfortably. Intercept is strongly negative: absent any deviation, nothing fires.
    private final double intercept;
    private final double wAmountZ;
    private final double wLogRatio;
    private final double wVelocity;
    private final double wNewIp;
    private final double wNewCurrency;

    public UnsupervisedAnomalyScorer() {
        this(-3.5, 0.8, 1.0, 1.2, 1.5, 1.5);
    }

    public UnsupervisedAnomalyScorer(double intercept, double wAmountZ, double wLogRatio,
                                     double wVelocity, double wNewIp, double wNewCurrency) {
        this.intercept = intercept;
        this.wAmountZ = wAmountZ;
        this.wLogRatio = wLogRatio;
        this.wVelocity = wVelocity;
        this.wNewIp = wNewIp;
        this.wNewCurrency = wNewCurrency;
    }

    @Override
    public RiskScore score(RiskFeatures f) {
        if (!f.isWarm()) {
            // No baseline yet: refuse to judge rather than flag every new account.
            return RiskScore.of(0.0);
        }

        double[] v = f.toVector();
        // Risk transforms: only deviations in the dangerous direction contribute.
        double rAmountZ = Math.max(0.0, v[0]);              // unusually large amount
        double rLogRatio = Math.max(0.0, v[1]);             // order-of-magnitude jump upward
        double rVelocity = Math.max(0.0, v[2] - 1.0);       // faster than the account's norm
        double rNewIp = v[3];                               // 0 or 1
        double rNewCurrency = v[4];                          // 0 or 1

        Map<String, Double> contributions = new LinkedHashMap<>();
        contributions.put("amountZScore", wAmountZ * rAmountZ);
        contributions.put("logAmountRatio", wLogRatio * rLogRatio);
        contributions.put("velocityRatio", wVelocity * rVelocity);
        contributions.put("newIp", wNewIp * rNewIp);
        contributions.put("newCurrency", wNewCurrency * rNewCurrency);

        double linear = intercept + contributions.values().stream().mapToDouble(Double::doubleValue).sum();
        return new RiskScore(sigmoid(linear), contributions);
    }

    @Override
    public String modelId() {
        return MODEL_ID;
    }

    private static double sigmoid(double x) {
        return 1.0 / (1.0 + Math.exp(-x));
    }
}
