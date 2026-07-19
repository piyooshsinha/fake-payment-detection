package com.fake.payment.processor.rules;

import com.fake.payment.common.CurrencyConverter;
import com.fake.payment.common.Payment;
import com.fake.payment.processor.model.FraudAlert;
import com.fake.payment.processor.model.Rules;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.io.Serializable;
import java.math.BigDecimal;

/**
 * Flags an account making more than {@code maxTransactions} payments inside the window.
 *
 * <p>Applied over <em>sliding</em> event-time windows. Tumbling windows — the obvious
 * implementation — are trivially evadable: with a one-minute tumble, five payments at
 * 11:59:50 followed by five at 12:00:10 are ten payments in twenty seconds that land in two
 * different windows and trigger nothing. A one-minute window sliding every ten seconds sees
 * the burst wherever it falls.
 *
 * <p>The cost is that one burst matches several overlapping windows, so this rule is expected
 * to emit repeats; {@code AlertDeduplicator} collapses them downstream.
 */
public final class VelocityRule {

    private VelocityRule() {
    }

    /** Rolling per-window state. Kept small: windows overlap, so this is held many times over. */
    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Accumulator implements Serializable {

        private static final long serialVersionUID = 1L;

        private long count;
        private BigDecimal totalBaseCurrency;
        private long firstEventTimeMillis;
        private long lastEventTimeMillis;
    }

    /**
     * Aggregating incrementally rather than buffering the payments themselves: with a
     * 60s/10s slide every payment belongs to six windows at once, and retaining full
     * payment objects in each is six copies of the stream in state.
     */
    public static class CountAggregate implements AggregateFunction<Payment, Accumulator, Accumulator> {

        private static final long serialVersionUID = 1L;

        private final CurrencyConverter converter;

        public CountAggregate(CurrencyConverter converter) {
            this.converter = converter;
        }

        @Override
        public Accumulator createAccumulator() {
            return new Accumulator(0L, BigDecimal.ZERO, Long.MAX_VALUE, Long.MIN_VALUE);
        }

        @Override
        public Accumulator add(Payment payment, Accumulator acc) {
            acc.setCount(acc.getCount() + 1);
            acc.setTotalBaseCurrency(acc.getTotalBaseCurrency()
                    .add(converter.toBaseCurrency(payment.getAmount(), payment.getCurrency())));
            acc.setFirstEventTimeMillis(Math.min(acc.getFirstEventTimeMillis(), payment.getTimestamp()));
            acc.setLastEventTimeMillis(Math.max(acc.getLastEventTimeMillis(), payment.getTimestamp()));
            return acc;
        }

        @Override
        public Accumulator getResult(Accumulator acc) {
            return acc;
        }

        @Override
        public Accumulator merge(Accumulator a, Accumulator b) {
            return new Accumulator(
                    a.getCount() + b.getCount(),
                    a.getTotalBaseCurrency().add(b.getTotalBaseCurrency()),
                    Math.min(a.getFirstEventTimeMillis(), b.getFirstEventTimeMillis()),
                    Math.max(a.getLastEventTimeMillis(), b.getLastEventTimeMillis()));
        }
    }

    public static class AlertWindowFunction
            extends ProcessWindowFunction<Accumulator, FraudAlert, String, TimeWindow> {

        private static final long serialVersionUID = 1L;

        private final int maxTransactions;

        private transient ObjectMapper mapper;

        public AlertWindowFunction(int maxTransactions) {
            this.maxTransactions = maxTransactions;
        }

        @Override
        public void open(Configuration parameters) {
            mapper = new ObjectMapper();
        }

        @Override
        public void process(String accountId, Context context, Iterable<Accumulator> results,
                            Collector<FraudAlert> out) {
            Accumulator acc = results.iterator().next();
            if (acc.getCount() <= maxTransactions) {
                return;
            }

            TimeWindow window = context.window();
            long windowSeconds = (window.getEnd() - window.getStart()) / 1000;

            ObjectNode details = mapper.createObjectNode();
            details.put("transactionCount", acc.getCount());
            details.put("totalBaseCurrency", acc.getTotalBaseCurrency());
            details.put("windowStartMillis", window.getStart());
            details.put("windowEndMillis", window.getEnd());
            details.put("firstEventTimeMillis", acc.getFirstEventTimeMillis());
            details.put("lastEventTimeMillis", acc.getLastEventTimeMillis());
            details.put("threshold", maxTransactions);

            out.collect(FraudAlert.builder()
                    .alertKey(Rules.ACCOUNT_VELOCITY + ":" + accountId + ":" + window.getEnd())
                    .ruleId(Rules.ACCOUNT_VELOCITY)
                    .subjectType(Rules.SUBJECT_ACCOUNT)
                    .subjectId(accountId)
                    .accountId(accountId)
                    .reason(String.format("%d payments in %ds (threshold %d) totalling %s %s",
                            acc.getCount(), windowSeconds, maxTransactions,
                            acc.getTotalBaseCurrency(), CurrencyConverter.BASE_CURRENCY))
                    .triggerValue(acc.getCount())
                    .triggerUnit(Rules.UNIT_TRANSACTIONS)
                    // One window length: every window overlapping this burst would otherwise
                    // report it again.
                    .suppressionMillis(window.getEnd() - window.getStart())
                    .detailsJson(details.toString())
                    .eventTimeMillis(window.getEnd())
                    .detectedAtMillis(context.currentProcessingTime())
                    .build());
        }
    }
}
