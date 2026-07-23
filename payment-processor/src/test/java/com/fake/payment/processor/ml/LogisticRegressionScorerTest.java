package com.fake.payment.processor.ml;

import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class LogisticRegressionScorerTest {

    private static RiskFeatures warm(double z, double logRatio, double velocity, double newIp, double newCurrency) {
        return new RiskFeatures(z, logRatio, velocity, newIp, newCurrency, 100, true, 500.0);
    }

    @Test
    void appliesTrainedCoefficientsThroughTheSigmoid() {
        // bias 0, weight 1 on amountZScore only: linear = 2, sigmoid(2) ≈ 0.8808.
        LogisticRegressionScorer scorer = new LogisticRegressionScorer(
                "test-model", 0.0, Map.of("amountZScore", 1.0));
        RiskScore score = scorer.score(warm(2, 0, 0, 0, 0));
        assertEquals(0.8808, score.score(), 1e-3);
        assertEquals("test-model", scorer.modelId());
    }

    @Test
    void featuresAbsentFromTheModelWeighNothing() {
        LogisticRegressionScorer scorer = new LogisticRegressionScorer(
                "m", 0.0, Map.of("amountZScore", 1.0));
        // newIp has no coefficient, so it must not move the score.
        RiskScore withNewIp = scorer.score(warm(2, 0, 0, 1, 0));
        assertEquals(0.8808, withNewIp.score(), 1e-3);
    }

    @Test
    void doesNotScoreBeforeWarmup() {
        LogisticRegressionScorer scorer = new LogisticRegressionScorer(
                "m", 5.0, Map.of("amountZScore", 1.0));
        RiskFeatures cold = new RiskFeatures(9, 9, 9, 1, 1, 1, false, 500.0);
        assertEquals(0.0, scorer.score(cold).score(), "pre-baseline features are unreliable for any model");
    }

    @Test
    void loadsFromAPropertiesModelFile() {
        Properties props = new Properties();
        props.setProperty("model.id", "logreg-2026-07-01");
        props.setProperty("bias", "-1.0");
        props.setProperty("w.amountZScore", "0.5");
        props.setProperty("w.newIp", "2.0");

        LogisticRegressionScorer scorer = LogisticRegressionScorer.fromProperties(props, "fallback");
        assertEquals("logreg-2026-07-01", scorer.modelId());
        // linear = -1 + 0.5*4 + 2*1 = 3, sigmoid(3) ≈ 0.9526
        assertEquals(0.9526, scorer.score(warm(4, 0, 0, 1, 0)).score(), 1e-3);
    }

    @Test
    void refusesAModelFileWithoutABias() {
        // No bias means an all-zero-feature payment scores 0.5 — an accidental flag-everything
        // model. Fail loudly rather than load it.
        Properties props = new Properties();
        props.setProperty("w.amountZScore", "0.5");
        assertThrows(IllegalArgumentException.class,
                () -> LogisticRegressionScorer.fromProperties(props, "fallback"));
    }

    @Test
    void fallsBackToTheFileNameWhenNoModelIdIsGiven() {
        Properties props = new Properties();
        props.setProperty("bias", "0.0");
        LogisticRegressionScorer scorer = LogisticRegressionScorer.fromProperties(props, "model-v7.properties");
        assertEquals("model-v7.properties", scorer.modelId());
    }

    @Test
    void contributionsAreExactForALinearModel() {
        LogisticRegressionScorer scorer = new LogisticRegressionScorer(
                "m", 0.0, Map.of("amountZScore", 0.5, "newIp", 2.0));
        RiskScore score = scorer.score(warm(4, 0, 0, 1, 0));
        assertEquals(2.0, score.contributions().get("amountZScore"), 1e-9);
        assertEquals(2.0, score.contributions().get("newIp"), 1e-9);
        assertTrue(score.contributions().containsKey("velocityRatio"));
    }
}
