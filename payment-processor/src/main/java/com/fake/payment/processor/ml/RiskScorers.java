package com.fake.payment.processor.ml;

import com.fake.payment.processor.config.JobConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Files;
import java.nio.file.Path;

/** Builds the configured {@link RiskScorer}, resolved once on the driver before the job runs. */
public final class RiskScorers {

    private static final Logger log = LoggerFactory.getLogger(RiskScorers.class);

    private RiskScorers() {
    }

    public static RiskScorer fromConfig(JobConfig config) {
        if ("logistic".equals(config.mlModel())) {
            Path path = Path.of(config.mlModelFile());
            if (Files.isReadable(path)) {
                RiskScorer scorer = LogisticRegressionScorer.fromFile(path);
                log.info("Loaded logistic risk model '{}' from {}", scorer.modelId(), path);
                return scorer;
            }
            // Falling back rather than failing: losing the trained model should degrade to the
            // rules-plus-unsupervised floor, not take fraud detection down entirely. Loud on
            // purpose — a silently-unloaded model is a model nobody notices has stopped scoring.
            log.error("ml.model=logistic but model file {} is not readable; falling back to the "
                    + "unsupervised scorer", path);
        }
        return new UnsupervisedAnomalyScorer();
    }
}
