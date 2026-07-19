package com.fake.payment.processor.parse;

import com.fake.payment.common.CurrencyConverter;
import com.fake.payment.common.Payment;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;

/**
 * Turns raw Kafka payloads into {@link Payment}s, routing anything it cannot use to a side
 * output instead of throwing.
 *
 * <p>This is the difference between one bad message and an outage. A parse exception thrown
 * here fails the task; Flink restarts from the last checkpoint, replays the same message,
 * and throws again — the job crash-loops forever on a single malformed record, and no
 * payments are evaluated in the meantime.
 */
public class ParsePaymentFunction extends ProcessFunction<String, Payment> {

    private static final long serialVersionUID = 1L;

    private static final Logger log = LoggerFactory.getLogger(ParsePaymentFunction.class);

    /** Records that could not be turned into an evaluable payment, as JSON envelopes. */
    public static final OutputTag<String> DEAD_LETTER = new OutputTag<>("dead-letter") {
    };

    /** Cap on how much of a rejected payload is echoed into the dead-letter envelope. */
    private static final int MAX_ECHOED_PAYLOAD = 2_000;

    private final CurrencyConverter currencyConverter;

    private transient ObjectMapper mapper;

    public ParsePaymentFunction(CurrencyConverter currencyConverter) {
        this.currencyConverter = currencyConverter;
    }

    @Override
    public void open(Configuration parameters) {
        mapper = new ObjectMapper().disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
    }

    @Override
    public void processElement(String raw, Context ctx, Collector<Payment> out) {
        Payment payment;
        try {
            payment = mapper.readValue(raw, Payment.class);
        } catch (Exception e) {
            deadLetter(ctx, raw, "UNPARSEABLE", e.getClass().getSimpleName() + ": " + e.getMessage());
            return;
        }

        String rejection = validate(payment);
        if (rejection != null) {
            deadLetter(ctx, raw, "INVALID", rejection);
            return;
        }

        out.collect(payment);
    }

    /** @return null when the payment is usable, otherwise why it is not. */
    private String validate(Payment payment) {
        if (payment.getAccountId() == null || payment.getAccountId().isBlank()) {
            return "accountId is missing";
        }
        if (payment.getTransactionId() == null || payment.getTransactionId().isBlank()) {
            return "transactionId is missing";
        }
        BigDecimal amount = payment.getAmount();
        if (amount == null || amount.signum() <= 0) {
            return "amount is missing or not positive";
        }
        if (!currencyConverter.supports(payment.getCurrency())) {
            // Guessing USD here would either flag every large-denomination payment or let a
            // genuinely large one through. Neither is acceptable, so it goes to the DLQ.
            return "unsupported currency: " + payment.getCurrency();
        }
        if (payment.getTimestamp() <= 0) {
            return "timestamp is missing";
        }
        return null;
    }

    private void deadLetter(Context ctx, String raw, String reason, String detail) {
        log.warn("Dead-lettering record ({}): {}", reason, detail);
        ObjectNode envelope = mapper.createObjectNode();
        envelope.put("reason", reason);
        envelope.put("detail", detail);
        envelope.put("receivedAtMillis", ctx.timerService().currentProcessingTime());
        envelope.put("payload", raw == null ? null
                : raw.substring(0, Math.min(raw.length(), MAX_ECHOED_PAYLOAD)));
        ctx.output(DEAD_LETTER, envelope.toString());
    }
}
