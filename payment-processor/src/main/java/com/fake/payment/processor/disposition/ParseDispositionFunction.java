package com.fake.payment.processor.disposition;

import com.fake.payment.common.Disposition;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Parses analyst verdicts off the dispositions topic, routing anything unusable to the
 * dead-letter topic instead of throwing.
 *
 * <p>Same discipline as the payment parser, and for the same reason: a single malformed verdict
 * must not crash-loop the job. But the stakes are quieter here — a lost payment is a missed
 * fraud check, a lost verdict is one missing training label — so the bar for a record being
 * "usable" is just that it names an alert and carries a verdict we can learn from.
 */
public class ParseDispositionFunction extends ProcessFunction<String, Disposition> {

    private static final long serialVersionUID = 1L;

    private static final Logger log = LoggerFactory.getLogger(ParseDispositionFunction.class);

    public static final OutputTag<String> DEAD_LETTER = new OutputTag<>("disposition-dead-letter") {
    };

    private static final int MAX_ECHOED_PAYLOAD = 2_000;

    private transient ObjectMapper mapper;

    @Override
    public void open(Configuration parameters) {
        mapper = new ObjectMapper().disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES);
    }

    @Override
    public void processElement(String raw, Context ctx, Collector<Disposition> out) {
        Disposition disposition;
        try {
            disposition = mapper.readValue(raw, Disposition.class);
        } catch (Exception e) {
            deadLetter(ctx, raw, "UNPARSEABLE", e.getClass().getSimpleName() + ": " + e.getMessage());
            return;
        }

        if (disposition.getAlertKey() == null || disposition.getAlertKey().isBlank()) {
            deadLetter(ctx, raw, "INVALID", "alertKey is missing");
            return;
        }
        if (disposition.getVerdict() == null) {
            deadLetter(ctx, raw, "INVALID", "verdict is missing or not a recognised value");
            return;
        }
        out.collect(disposition);
    }

    private void deadLetter(Context ctx, String raw, String reason, String detail) {
        log.warn("Dead-lettering disposition ({}): {}", reason, detail);
        ObjectNode envelope = mapper.createObjectNode();
        envelope.put("kind", "disposition");
        envelope.put("reason", reason);
        envelope.put("detail", detail);
        envelope.put("receivedAtMillis", ctx.timerService().currentProcessingTime());
        envelope.put("payload", raw == null ? null
                : raw.substring(0, Math.min(raw.length(), MAX_ECHOED_PAYLOAD)));
        ctx.output(DEAD_LETTER, envelope.toString());
    }
}
