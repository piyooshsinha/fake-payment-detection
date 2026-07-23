package com.fake.payment.processor.ml;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;

/**
 * The supervised seam: a logistic-regression model whose coefficients were trained offline on
 * labeled data and are loaded here to score live payments.
 *
 * <p>It reads the same {@link RiskFeatures} the unsupervised scorer does — one feature
 * definition, no training/serving skew — but where the unsupervised weights are hand-set, these
 * are learned from confirmed-fraud and false-positive labels via the training join. The whole
 * disposition-capture loop exists to produce the file this class loads.
 *
 * <p>Logistic regression on purpose, not because nothing better exists. It is linear and
 * therefore its per-feature contributions are exact and explainable — an analyst gets "flagged
 * because the amount was 6σ high and the IP was new," not an opaque number — and it retrains in
 * seconds when new labels arrive. Swap in gradient boosting or an ONNX-exported network behind
 * this same interface once the label volume justifies the loss of explainability.
 *
 * <p>Coefficients are carried as fields so they travel with the serialized operator; the file
 * is read once at construction on the driver, never per record.
 */
public final class LogisticRegressionScorer implements RiskScorer {

    private static final long serialVersionUID = 1L;

    private final String modelId;
    private final double intercept;
    /** Aligned to {@link RiskFeatures#NAMES}; a feature absent from the model file weighs 0. */
    private final double[] weights;

    public LogisticRegressionScorer(String modelId, double intercept, Map<String, Double> weightsByName) {
        this.modelId = modelId;
        this.intercept = intercept;
        this.weights = new double[RiskFeatures.NAMES.length];
        for (int i = 0; i < RiskFeatures.NAMES.length; i++) {
            this.weights[i] = weightsByName.getOrDefault(RiskFeatures.NAMES[i], 0.0);
        }
    }

    /**
     * Loads a model from a Java properties file:
     * <pre>
     *   model.id=logreg-2026-07-01
     *   bias=-2.3
     *   w.amountZScore=0.51
     *   w.newIp=1.10
     * </pre>
     * Any feature without a {@code w.<name>} entry defaults to weight 0, so the file can be
     * written by a training script that only emits the features it kept.
     *
     * @throws IllegalArgumentException if the file is missing {@code bias}, which would make an
     *         all-zero-feature payment score 0.5 — an accidental flag-everything model.
     */
    public static LogisticRegressionScorer fromFile(Path path) {
        Properties props = new Properties();
        try (InputStream in = Files.newInputStream(path)) {
            props.load(in);
        } catch (IOException e) {
            throw new UncheckedIOException("Could not read model file " + path, e);
        }
        return fromProperties(props, path.getFileName().toString());
    }

    static LogisticRegressionScorer fromProperties(Properties props, String fallbackId) {
        if (props.getProperty("bias") == null) {
            throw new IllegalArgumentException(
                    "Model file has no 'bias'; refusing to load a model that would score every "
                            + "payment 0.5 on all-zero features");
        }
        double bias = Double.parseDouble(props.getProperty("bias").trim());
        String modelId = props.getProperty("model.id", fallbackId);

        Map<String, Double> weights = new LinkedHashMap<>();
        for (String name : RiskFeatures.NAMES) {
            String raw = props.getProperty("w." + name);
            if (raw != null) {
                weights.put(name, Double.parseDouble(raw.trim()));
            }
        }
        return new LogisticRegressionScorer(modelId, bias, weights);
    }

    @Override
    public RiskScore score(RiskFeatures f) {
        if (!f.isWarm()) {
            // Same guard as the unsupervised scorer: pre-baseline features are unreliable
            // regardless of how good the model is, so it must not judge them.
            return RiskScore.of(0.0);
        }

        double[] v = f.toVector();
        Map<String, Double> contributions = new LinkedHashMap<>();
        double linear = intercept;
        for (int i = 0; i < RiskFeatures.NAMES.length; i++) {
            double contribution = weights[i] * v[i];
            contributions.put(RiskFeatures.NAMES[i], contribution);
            linear += contribution;
        }
        return new RiskScore(sigmoid(linear), contributions);
    }

    @Override
    public String modelId() {
        return modelId;
    }

    private static double sigmoid(double x) {
        return 1.0 / (1.0 + Math.exp(-x));
    }
}
