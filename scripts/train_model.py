#!/usr/bin/env python3
"""Train the supervised risk model from analyst-labeled alerts.

This closes the ML loop. The processor records each ML alert's feature vector in
``fraud_alerts.details``; analysts label alerts through ``POST /api/v1/dispositions``; the
``training_examples`` view joins the two into labeled feature rows. This script reads those
rows, fits a logistic regression, and writes the ``model.properties`` file the Flink job loads
when ``ml.model=logistic``.

Deliberately dependency-free — plain ``python3``, no numpy or scikit-learn — so it runs anywhere
the database export can reach. Logistic regression on purpose: linear, so its per-feature
weights stay explainable, and it trains in a blink on the label volumes a fraud team produces.
Swap in something heavier behind the same file format once the labels justify it.

Usage
-----
Export the labeled examples and train:

    docker compose exec -T postgres \\
        psql -U "$DB_USERNAME" -d "$DB_NAME" \\
        -c "\\copy (SELECT * FROM training_examples) TO STDOUT CSV HEADER" \\
        > training.csv

    python3 scripts/train_model.py training.csv --out risk-model.properties

Then point the job at it:

    ML_MODEL=logistic ML_MODEL_FILE=risk-model.properties

The feature column names in the CSV (snake_case, from the SQL view) are mapped to the model's
feature names (camelCase, the contract in RiskFeatures.NAMES). Keep the two in step.
"""

import argparse
import csv
import math
import sys
from datetime import date

# CSV column (from training_examples) -> model feature name (RiskFeatures.NAMES order).
FEATURE_COLUMNS = [
    ("amount_z_score", "amountZScore"),
    ("log_amount_ratio", "logAmountRatio"),
    ("velocity_ratio", "velocityRatio"),
    ("new_ip", "newIp"),
    ("new_currency", "newCurrency"),
]

TRUE_STRINGS = {"t", "true", "1", "yes"}


def load(path):
    """Reads the CSV into (feature_rows, labels). Rows with unparseable cells are skipped."""
    rows, labels = [], []
    with open(path, newline="") as fh:
        reader = csv.DictReader(fh)
        missing = [c for c, _ in FEATURE_COLUMNS if c not in reader.fieldnames]
        if "is_fraud" not in (reader.fieldnames or []):
            sys.exit("CSV has no 'is_fraud' column — export the training_examples view, not raw alerts")
        if missing:
            sys.exit(f"CSV is missing feature columns: {missing}")
        for line in reader:
            try:
                features = [float(line[col]) for col, _ in FEATURE_COLUMNS]
            except (TypeError, ValueError):
                # A null feature means the alert predates this feature; skip rather than guess.
                continue
            rows.append(features)
            labels.append(1.0 if str(line["is_fraud"]).strip().lower() in TRUE_STRINGS else 0.0)
    return rows, labels


def sigmoid(x):
    # Numerically stable both ways so a confident example does not overflow exp().
    if x >= 0:
        return 1.0 / (1.0 + math.exp(-x))
    z = math.exp(x)
    return z / (1.0 + z)


def train(rows, labels, epochs=2000, lr=0.1, l2=1e-3):
    """Batch gradient descent on the raw features, matching how the scorer applies weights."""
    n_features = len(FEATURE_COLUMNS)
    weights = [0.0] * n_features
    bias = 0.0
    n = len(rows)

    # Standardize for a well-conditioned descent, then fold the scaling back into the raw-feature
    # weights at the end — the serving scorer sees raw features, so the file must be in raw terms.
    means = [sum(r[j] for r in rows) / n for j in range(n_features)]
    stds = []
    for j in range(n_features):
        var = sum((r[j] - means[j]) ** 2 for r in rows) / n
        stds.append(math.sqrt(var) if var > 1e-12 else 1.0)
    scaled = [[(r[j] - means[j]) / stds[j] for j in range(n_features)] for r in rows]

    for _ in range(epochs):
        grad_w = [0.0] * n_features
        grad_b = 0.0
        for i in range(n):
            pred = sigmoid(bias + sum(weights[j] * scaled[i][j] for j in range(n_features)))
            error = pred - labels[i]
            for j in range(n_features):
                grad_w[j] += error * scaled[i][j]
            grad_b += error
        for j in range(n_features):
            weights[j] -= lr * (grad_w[j] / n + l2 * weights[j])
        bias -= lr * (grad_b / n)

    # Un-standardize: w_raw = w_scaled / std ; bias_raw = bias - sum(w_scaled * mean / std).
    raw_weights = [weights[j] / stds[j] for j in range(n_features)]
    raw_bias = bias - sum(weights[j] * means[j] / stds[j] for j in range(n_features))
    return raw_bias, raw_weights


def evaluate(rows, labels, bias, weights):
    """Training-set accuracy and base rate, so an obviously broken fit is caught before shipping."""
    correct = frauds = 0
    for r, y in zip(rows, labels):
        pred = sigmoid(bias + sum(weights[j] * r[j] for j in range(len(weights))))
        correct += (1 if pred >= 0.5 else 0) == int(y)
        frauds += int(y)
    return correct / len(rows), frauds / len(rows)


def write_model(path, bias, weights, n_examples, fraud_rate):
    model_id = f"logreg-{date.today().isoformat()}"
    with open(path, "w") as fh:
        fh.write("# Trained by scripts/train_model.py from the training_examples view.\n")
        fh.write(f"# Examples: {n_examples}, fraud rate: {fraud_rate:.3f}\n")
        fh.write("# Load with ML_MODEL=logistic ML_MODEL_FILE=<this file>.\n")
        fh.write(f"model.id={model_id}\n")
        fh.write(f"bias={bias:.6f}\n")
        for (_, name), w in zip(FEATURE_COLUMNS, weights):
            fh.write(f"w.{name}={w:.6f}\n")
    return model_id


def main():
    parser = argparse.ArgumentParser(description="Train the supervised risk model from labeled alerts.")
    parser.add_argument("csv", help="training_examples export (CSV with header)")
    parser.add_argument("--out", default="risk-model.properties", help="output model file")
    parser.add_argument("--min-examples", type=int, default=50,
                        help="refuse to train on fewer labels than this")
    args = parser.parse_args()

    rows, labels = load(args.csv)
    if len(rows) < args.min_examples:
        sys.exit(f"Only {len(rows)} usable labeled examples; need at least {args.min_examples}. "
                 f"Collect more dispositions before training — a model fit on a handful of labels "
                 f"is worse than the unsupervised scorer it would replace.")
    if len(set(labels)) < 2:
        sys.exit("Labels are all one class; a classifier needs both confirmed fraud and false positives.")

    bias, weights = train(rows, labels)
    accuracy, fraud_rate = evaluate(rows, labels, bias, weights)
    model_id = write_model(args.out, bias, weights, len(rows), fraud_rate)

    print(f"Trained {model_id} on {len(rows)} examples (fraud rate {fraud_rate:.1%})")
    print(f"Training-set accuracy: {accuracy:.1%}")
    print(f"Wrote {args.out}. Coefficients:")
    print(f"  bias = {bias:+.4f}")
    for (_, name), w in zip(FEATURE_COLUMNS, weights):
        print(f"  {name:16} {w:+.4f}")


if __name__ == "__main__":
    main()
