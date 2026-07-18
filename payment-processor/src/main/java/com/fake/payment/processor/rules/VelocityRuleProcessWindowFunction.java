package com.fake.payment.processor.rules;

import com.fake.payment.processor.model.FraudAlert;
import com.fake.payment.processor.model.Payment;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.sql.Timestamp;

public class VelocityRuleProcessWindowFunction extends ProcessWindowFunction<Payment, FraudAlert, String, TimeWindow> {

    private final int maxTransactionsPerWindow;

    public VelocityRuleProcessWindowFunction(int maxTransactionsPerWindow) {
        this.maxTransactionsPerWindow = maxTransactionsPerWindow;
    }

    @Override
    public void process(String accountId, Context context, Iterable<Payment> elements, Collector<FraudAlert> out) throws Exception {
        int count = 0;
        double totalAmount = 0.0;
        
        for (Payment p : elements) {
            count++;
            totalAmount += p.getAmount();
        }

        if (count > maxTransactionsPerWindow) {
            FraudAlert alert = new FraudAlert(
                    accountId,
                    "High Velocity: " + count + " transactions in 1 minute",
                    count,
                    new Timestamp(System.currentTimeMillis())
            );
            out.collect(alert);
        }
    }
}
