package com.fake.payment.processor.ml;

import com.fake.payment.common.Payment;

import java.io.Serializable;

/**
 * A payment paired with the features extracted from its account's history.
 *
 * <p>Carries the two apart so the stateful feature extraction and the stateless scoring can be
 * separate operators: extraction emits this, the scoring rule consumes it. The payment travels
 * along because the alert needs the account id, transaction id, and event time.
 */
public final class ScoredPayment implements Serializable {

    private static final long serialVersionUID = 1L;

    private final Payment payment;
    private final RiskFeatures features;

    public ScoredPayment(Payment payment, RiskFeatures features) {
        this.payment = payment;
        this.features = features;
    }

    public Payment payment() {
        return payment;
    }

    public RiskFeatures features() {
        return features;
    }
}
