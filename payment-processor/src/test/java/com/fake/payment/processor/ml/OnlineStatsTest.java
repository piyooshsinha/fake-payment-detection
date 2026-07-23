package com.fake.payment.processor.ml;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class OnlineStatsTest {

    @Test
    void freshStatsHaveNoBaseline() {
        OnlineStats stats = new OnlineStats(0.5);
        assertEquals(0, stats.count());
        assertEquals(0.0, stats.mean());
        assertEquals(0.0, stats.stdDev());
        assertEquals(0.0, stats.zScore(100), "no baseline yet, so no deviation to report");
    }

    @Test
    void firstValueBecomesTheMeanWithZeroSpread() {
        OnlineStats stats = new OnlineStats(0.5);
        stats.update(10);
        assertEquals(1, stats.count());
        assertEquals(10.0, stats.mean());
        assertEquals(0.0, stats.variance());
    }

    @Test
    void ewmaMeanAndVarianceMatchTheHandComputedValues() {
        // alpha=0.5: after 10 then 20, mean=15, variance=25, std=5.
        OnlineStats stats = new OnlineStats(0.5);
        stats.update(10);
        stats.update(20);
        assertEquals(15.0, stats.mean(), 1e-9);
        assertEquals(25.0, stats.variance(), 1e-9);
        assertEquals(5.0, stats.stdDev(), 1e-9);
        assertEquals(2.0, stats.zScore(25), 1e-9, "(25 - 15) / 5");
    }

    @Test
    void aConstantStreamHasNoSpreadSoNothingLooksAnomalous() {
        OnlineStats stats = new OnlineStats(0.3);
        for (int i = 0; i < 10; i++) {
            stats.update(7.0);
        }
        assertEquals(7.0, stats.mean(), 1e-9);
        assertTrue(stats.stdDev() < 1e-6);
        // Guard against divide-by-zero: a z-score against zero spread is 0, not infinity.
        assertEquals(0.0, stats.zScore(1000));
    }

    @Test
    void aClearOutlierProducesALargeZScore() {
        OnlineStats stats = new OnlineStats(0.3);
        for (double v : new double[]{95, 105, 90, 110, 100, 98, 102}) {
            stats.update(v);
        }
        assertTrue(stats.zScore(500) > 5.0, "a value far outside the range should be many sigma out");
    }

    @Test
    void newerValuesWeighMoreThanAncientOnes() {
        // A regime change should be absorbed, not diluted forever by old history.
        OnlineStats stats = new OnlineStats(0.5);
        for (int i = 0; i < 20; i++) {
            stats.update(10);
        }
        for (int i = 0; i < 20; i++) {
            stats.update(1000);
        }
        assertTrue(stats.mean() > 900, "mean should have moved to the new regime, was " + stats.mean());
    }

    @Test
    void rejectsAnInvalidAlpha() {
        assertThrows(IllegalArgumentException.class, () -> new OnlineStats(0.0));
        assertThrows(IllegalArgumentException.class, () -> new OnlineStats(1.5));
    }
}
