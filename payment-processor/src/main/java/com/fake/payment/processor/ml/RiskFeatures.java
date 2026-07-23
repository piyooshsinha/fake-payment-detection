package com.fake.payment.processor.ml;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.Serializable;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * The feature vector scored for one payment, derived from that account's own history.
 *
 * <p>One schema feeds three things, and that is deliberate: the live scorer consumes it, the
 * alert stores it (so an analyst sees why the model fired), and the training join reads it back
 * from storage to build labeled examples. If these three ever used different feature
 * definitions the model would train on one thing and serve another — the classic training/
 * serving skew bug — so there is exactly one definition, here.
 *
 * <p>The order in {@link #NAMES} is the contract with {@link LogisticRegressionScorer}: a
 * trained model's coefficients are aligned to this order, so it must never be reordered, only
 * appended to.
 */
public final class RiskFeatures implements Serializable {

    private static final long serialVersionUID = 1L;

    /** The scored features, in a fixed order that trained coefficients align to. Append-only. */
    public static final String[] NAMES = {
            "amountZScore",
            "logAmountRatio",
            "velocityRatio",
            "newIp",
            "newCurrency",
    };

    private final double amountZScore;
    private final double logAmountRatio;
    private final double velocityRatio;
    private final double newIp;
    private final double newCurrency;

    /** Payments seen for this account before this one; context, not a scored feature. */
    private final long accountHistoryCount;

    /**
     * Whether the account's baseline is established. Below the warmup threshold the features
     * above are not trustworthy — a brand-new account has no "normal" to deviate from, and
     * scoring its first payments as anomalous would flag every genuine new customer.
     */
    private final boolean warm;

    /** Raw base-currency amount, carried for the alert and audit; not a scored feature. */
    private final double amountBaseCurrency;

    public RiskFeatures(double amountZScore, double logAmountRatio, double velocityRatio,
                        double newIp, double newCurrency, long accountHistoryCount,
                        boolean warm, double amountBaseCurrency) {
        this.amountZScore = amountZScore;
        this.logAmountRatio = logAmountRatio;
        this.velocityRatio = velocityRatio;
        this.newIp = newIp;
        this.newCurrency = newCurrency;
        this.accountHistoryCount = accountHistoryCount;
        this.warm = warm;
        this.amountBaseCurrency = amountBaseCurrency;
    }

    /** The scored features, aligned to {@link #NAMES}. */
    public double[] toVector() {
        return new double[]{amountZScore, logAmountRatio, velocityRatio, newIp, newCurrency};
    }

    public boolean isWarm() {
        return warm;
    }

    public long accountHistoryCount() {
        return accountHistoryCount;
    }

    public double amountBaseCurrency() {
        return amountBaseCurrency;
    }

    /** Feature name to value, for embedding in the alert's JSON details and the training join. */
    public Map<String, Double> asMap() {
        double[] v = toVector();
        Map<String, Double> map = new LinkedHashMap<>();
        for (int i = 0; i < NAMES.length; i++) {
            map.put(NAMES[i], v[i]);
        }
        return map;
    }

    /** Renders the features (and context) as a JSON object for {@code fraud_alerts.details}. */
    public ObjectNode toJson(ObjectMapper mapper) {
        ObjectNode node = mapper.createObjectNode();
        asMap().forEach(node::put);
        node.put("accountHistoryCount", accountHistoryCount);
        node.put("warm", warm);
        node.put("amountBaseCurrency", amountBaseCurrency);
        return node;
    }

    @Override
    public String toString() {
        return "RiskFeatures" + asMap() + "{history=" + accountHistoryCount + ", warm=" + warm + "}";
    }
}
