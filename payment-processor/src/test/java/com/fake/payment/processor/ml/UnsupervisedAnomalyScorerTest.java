package com.fake.payment.processor.ml;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class UnsupervisedAnomalyScorerTest {

    private final UnsupervisedAnomalyScorer scorer = new UnsupervisedAnomalyScorer();

    /** amountZScore, logAmountRatio, velocityRatio, newIp, newCurrency. */
    private static RiskFeatures features(double z, double logRatio, double velocity, double newIp,
                                         double newCurrency, boolean warm) {
        return new RiskFeatures(z, logRatio, velocity, newIp, newCurrency, 100, warm, 500.0);
    }

    @Test
    void refusesToJudgeBeforeWarmup() {
        // A brand-new account has no baseline; scoring its first payment as anomalous would flag
        // every genuine new customer.
        RiskScore score = scorer.score(features(9, 5, 10, 1, 1, false));
        assertEquals(0.0, score.score());
    }

    @Test
    void aNormalPaymentScoresLow() {
        RiskScore score = scorer.score(features(0, 0, 1, 0, 0, true));
        assertTrue(score.score() < 0.1, "a payment matching the baseline should not fire, was " + score.score());
    }

    @Test
    void aPaymentSmallerThanUsualIsNotSuspicious() {
        // Amount features are one-sided: far below the baseline is not fraud-shaped.
        RiskScore score = scorer.score(features(-8, -4, 1, 0, 0, true));
        assertTrue(score.score() < 0.1, "under-spend should score low, was " + score.score());
    }

    @Test
    void aLargeAmountAnomalyFires() {
        RiskScore score = scorer.score(features(6, 3, 1, 0, 0, true));
        assertTrue(score.score() > 0.5, "a 6-sigma, order-of-magnitude payment should fire, was " + score.score());
    }

    @Test
    void multipleWeakSignalsCombineToFire() {
        // No single signal is damning, but a new IP + new currency + mild amount bump together
        // are the shape of account takeover.
        RiskScore score = scorer.score(features(1.5, 0.5, 1, 1, 1, true));
        assertTrue(score.score() > 0.5, "combined signals should fire, was " + score.score());
    }

    @Test
    void oneWeakSignalAloneDoesNotFire() {
        RiskScore newIpOnly = scorer.score(features(0, 0, 1, 1, 0, true));
        assertTrue(newIpOnly.score() < 0.5, "a new IP alone is not enough, was " + newIpOnly.score());
    }

    @Test
    void contributionsExplainTheScore() {
        RiskScore score = scorer.score(features(6, 0, 1, 0, 1, true));
        assertTrue(score.contributions().get("amountZScore") > 0);
        assertTrue(score.contributions().get("newCurrency") > 0);
        assertEquals(0.0, score.contributions().get("velocityRatio"), 1e-9);
        // The dominant driver should surface first.
        assertEquals("amountZScore", score.topContributions(1).get(0).getKey());
    }

    @Test
    void reportsItsModelId() {
        assertEquals("unsupervised-anomaly-v1", scorer.modelId());
    }
}
