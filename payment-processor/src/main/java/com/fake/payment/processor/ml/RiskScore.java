package com.fake.payment.processor.ml;

import java.io.Serializable;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The output of scoring one payment: a probability-like risk in [0, 1] plus the per-feature
 * contributions that produced it.
 *
 * <p>The contributions are not decoration. A fraud model that only emits a number is
 * operationally useless — an analyst cannot action "0.83" — so every alert carries which
 * features drove the score, which is also what makes a linear model worth keeping around even
 * once something fancier exists.
 */
public final class RiskScore implements Serializable {

    private static final long serialVersionUID = 1L;

    private final double score;
    private final Map<String, Double> contributions;

    public RiskScore(double score, Map<String, Double> contributions) {
        if (score < 0.0 || score > 1.0 || Double.isNaN(score)) {
            throw new IllegalArgumentException("score must be in [0, 1], was " + score);
        }
        this.score = score;
        this.contributions = contributions == null
                ? Collections.emptyMap()
                : Collections.unmodifiableMap(new LinkedHashMap<>(contributions));
    }

    public static RiskScore of(double score) {
        return new RiskScore(score, Collections.emptyMap());
    }

    public double score() {
        return score;
    }

    public Map<String, Double> contributions() {
        return contributions;
    }

    /** The {@code n} features that pushed the score up the most, largest first. */
    public List<Map.Entry<String, Double>> topContributions(int n) {
        return contributions.entrySet().stream()
                .sorted((a, b) -> Double.compare(b.getValue(), a.getValue()))
                .limit(n)
                .toList();
    }

    @Override
    public String toString() {
        return String.format("RiskScore{score=%.4f, contributions=%s}", score, contributions);
    }
}
