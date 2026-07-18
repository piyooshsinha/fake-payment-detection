package com.fake.payment.processor.rules;

import com.fake.payment.processor.model.Payment;
import org.apache.flink.api.common.functions.FilterFunction;

public class AmountRuleFilterFunction implements FilterFunction<Payment> {
    
    private final double threshold;
    
    public AmountRuleFilterFunction(double threshold) {
        this.threshold = threshold;
    }

    @Override
    public boolean filter(Payment payment) throws Exception {
        return payment.getAmount() > threshold;
    }
}
