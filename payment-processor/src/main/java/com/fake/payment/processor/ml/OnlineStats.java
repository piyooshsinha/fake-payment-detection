package com.fake.payment.processor.ml;

import java.io.Serializable;

/**
 * Exponentially weighted online mean and variance over a stream of values.
 *
 * <p>This is the "learning" in the unsupervised scorer: each account's baseline is built from
 * its own history, one update at a time, with no batch and no labels. Exponential weighting
 * (rather than a plain running average) means a genuine change in an account's behaviour is
 * absorbed within roughly {@code 1/alpha} payments instead of being diluted forever by ancient
 * history — a dormant account that becomes active should not be judged against its behaviour
 * from a year ago.
 *
 * <p>Variance uses West's incremental EWMA formulation, which is numerically stable and never
 * materialises the value history. Held in Flink keyed state, so it must stay small and
 * serializable.
 */
public final class OnlineStats implements Serializable {

    private static final long serialVersionUID = 1L;

    private final double alpha;
    private long count;
    private double mean;
    private double variance;

    public OnlineStats(double alpha) {
        if (alpha <= 0.0 || alpha > 1.0) {
            throw new IllegalArgumentException("alpha must be in (0, 1], was " + alpha);
        }
        this.alpha = alpha;
    }

    public void update(double value) {
        if (count == 0) {
            mean = value;
            variance = 0.0;
        } else {
            double diff = value - mean;
            double increment = alpha * diff;
            mean += increment;
            // West's EWMA variance: blends the previous variance with the current squared
            // deviation, weighted by alpha. Stable and allocation-free.
            variance = (1.0 - alpha) * (variance + diff * increment);
        }
        count++;
    }

    public long count() {
        return count;
    }

    public double mean() {
        return mean;
    }

    public double variance() {
        return Math.max(0.0, variance);
    }

    public double stdDev() {
        return Math.sqrt(variance());
    }

    /**
     * Standardised deviation of {@code value} from the current baseline.
     *
     * <p>Returns 0 when the standard deviation is negligible (a constant history), because a
     * z-score against zero spread is either 0 or infinite and neither is a useful signal. The
     * caller decides what to do about that via {@link #count()}.
     */
    public double zScore(double value) {
        double sd = stdDev();
        if (sd < 1e-9) {
            return 0.0;
        }
        return (value - mean) / sd;
    }
}
