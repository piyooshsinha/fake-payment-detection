package com.fake.payment.processor.parse;

import com.fake.payment.common.Payment;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.configuration.Configuration;

/** Wraps a payment that was dropped by the pipeline into the dead-letter envelope format. */
public class PaymentToDeadLetterJson extends RichMapFunction<Payment, String> {

    private static final long serialVersionUID = 1L;

    private final String reason;

    private transient ObjectMapper mapper;

    public PaymentToDeadLetterJson(String reason) {
        this.reason = reason;
    }

    @Override
    public void open(Configuration parameters) {
        mapper = new ObjectMapper();
    }

    @Override
    public String map(Payment payment) throws Exception {
        ObjectNode envelope = mapper.createObjectNode();
        envelope.put("reason", reason);
        envelope.put("detail", "arrived after the watermark had passed its window");
        envelope.put("receivedAtMillis", System.currentTimeMillis());
        envelope.set("payload", mapper.valueToTree(payment));
        return envelope.toString();
    }
}
