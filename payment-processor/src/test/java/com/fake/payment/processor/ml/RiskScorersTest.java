package com.fake.payment.processor.ml;

import com.fake.payment.processor.config.JobConfig;
import org.apache.flink.api.java.utils.ParameterTool;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

class RiskScorersTest {

    private static JobConfig config(Map<String, String> extra) {
        Map<String, String> params = new HashMap<>();
        params.put("jdbc.password", "unused");
        params.putAll(extra);
        return JobConfig.from(ParameterTool.fromMap(params));
    }

    @Test
    void defaultsToTheUnsupervisedScorer() {
        RiskScorer scorer = RiskScorers.fromConfig(config(Map.of()));
        assertInstanceOf(UnsupervisedAnomalyScorer.class, scorer);
        assertEquals("unsupervised-anomaly-v1", scorer.modelId());
    }

    @Test
    void loadsATrainedLogisticModelWhenConfigured(@TempDir Path dir) throws Exception {
        Path model = dir.resolve("model.properties");
        Files.writeString(model, "model.id=logreg-test\nbias=-1.0\nw.amountZScore=0.5\n");

        RiskScorer scorer = RiskScorers.fromConfig(config(Map.of(
                "ml.model", "logistic",
                "ml.model-file", model.toString())));
        assertInstanceOf(LogisticRegressionScorer.class, scorer);
        assertEquals("logreg-test", scorer.modelId());
    }

    @Test
    void fallsBackToUnsupervisedWhenTheModelFileIsMissing() {
        // Losing the trained model should degrade to the floor, not take detection down.
        RiskScorer scorer = RiskScorers.fromConfig(config(Map.of(
                "ml.model", "logistic",
                "ml.model-file", "/no/such/model/file.properties")));
        assertInstanceOf(UnsupervisedAnomalyScorer.class, scorer);
    }
}
