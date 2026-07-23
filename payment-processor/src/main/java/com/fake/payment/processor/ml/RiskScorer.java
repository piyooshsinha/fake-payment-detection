package com.fake.payment.processor.ml;

import java.io.Serializable;

/**
 * Turns a feature vector into a risk score. The seam the whole ML story hinges on.
 *
 * <p>Feature extraction is stateful and streaming; scoring is a pure function of the features.
 * Keeping them apart is what lets the model be swapped — unsupervised today, a trained model
 * tomorrow — without touching a line of the state management, and what lets each be tested in
 * isolation.
 *
 * <p>Held by a Flink operator, so implementations must be {@link Serializable} and must carry
 * their parameters as fields (a trained model's coefficients travel with the job, not fetched
 * per record).
 */
@FunctionalInterface
public interface RiskScorer extends Serializable {

    RiskScore score(RiskFeatures features);

    /**
     * Identifies the model and version that produced a score. Written onto every alert so a
     * finding can always be traced to the exact model that made it — indispensable the first
     * time a model change quietly shifts the alert rate.
     */
    default String modelId() {
        return "unspecified";
    }
}
