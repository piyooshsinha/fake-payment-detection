package com.fake.payment.processor.rules;

import com.fake.payment.common.Payment;
import com.fake.payment.processor.model.FraudAlert;
import com.fake.payment.processor.model.Rules;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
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
import java.util.LinkedHashSet;
import java.util.Set;

/**
 * Flags a single source address paying from more than {@code maxAccounts} distinct accounts
 * inside the window — the shape of card testing and of one operator driving many mule
 * accounts. Neither of the per-account rules can see this: each account on its own looks
 * unremarkable, and only the shared address ties them together.
 */
public final class IpFanoutRule {

    private IpFanoutRule() {
    }

    /**
     * Bound on retained account ids. A NAT gateway or mobile carrier address legitimately
     * fans out to thousands of accounts; without a cap that set is unbounded state, and the
     * rule has already fired long before the cap is reached anyway.
     */
    static final int MAX_TRACKED_ACCOUNTS = 1_000;

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Accumulator implements Serializable {

        private static final long serialVersionUID = 1L;

        /** Insertion-ordered so the alert's sample of accounts is stable across replays. */
        private Set<String> accountIds;
        private long paymentCount;
        private boolean truncated;
    }

    public static class DistinctAccountsAggregate
            implements AggregateFunction<Payment, Accumulator, Accumulator> {

        private static final long serialVersionUID = 1L;

        @Override
        public Accumulator createAccumulator() {
            return new Accumulator(new LinkedHashSet<>(), 0L, false);
        }

        @Override
        public Accumulator add(Payment payment, Accumulator acc) {
            acc.setPaymentCount(acc.getPaymentCount() + 1);
            if (acc.getAccountIds().size() < MAX_TRACKED_ACCOUNTS) {
                acc.getAccountIds().add(payment.getAccountId());
            } else if (!acc.getAccountIds().contains(payment.getAccountId())) {
                acc.setTruncated(true);
            }
            return acc;
        }

        @Override
        public Accumulator getResult(Accumulator acc) {
            return acc;
        }

        @Override
        public Accumulator merge(Accumulator a, Accumulator b) {
            Set<String> merged = new LinkedHashSet<>(a.getAccountIds());
            boolean truncated = a.isTruncated() || b.isTruncated();
            for (String accountId : b.getAccountIds()) {
                if (merged.size() >= MAX_TRACKED_ACCOUNTS) {
                    truncated = true;
                    break;
                }
                merged.add(accountId);
            }
            return new Accumulator(merged, a.getPaymentCount() + b.getPaymentCount(), truncated);
        }
    }

    public static class AlertWindowFunction
            extends ProcessWindowFunction<Accumulator, FraudAlert, String, TimeWindow> {

        private static final long serialVersionUID = 1L;

        /** How many account ids to name in the alert before it stops being readable. */
        private static final int SAMPLE_SIZE = 20;

        private final int maxAccounts;

        private transient ObjectMapper mapper;

        public AlertWindowFunction(int maxAccounts) {
            this.maxAccounts = maxAccounts;
        }

        @Override
        public void open(Configuration parameters) {
            mapper = new ObjectMapper();
        }

        @Override
        public void process(String ipAddress, Context context, Iterable<Accumulator> results,
                            Collector<FraudAlert> out) {
            Accumulator acc = results.iterator().next();
            int distinctAccounts = acc.getAccountIds().size();
            if (distinctAccounts <= maxAccounts) {
                return;
            }

            TimeWindow window = context.window();

            ArrayNode sample = mapper.createArrayNode();
            acc.getAccountIds().stream().limit(SAMPLE_SIZE).forEach(sample::add);

            ObjectNode details = mapper.createObjectNode();
            details.put("distinctAccounts", distinctAccounts);
            details.put("paymentCount", acc.getPaymentCount());
            details.put("accountsTruncated", acc.isTruncated());
            details.set("accountSample", sample);
            details.put("windowStartMillis", window.getStart());
            details.put("windowEndMillis", window.getEnd());
            details.put("threshold", maxAccounts);

            out.collect(FraudAlert.builder()
                    .alertKey(Rules.IP_ACCOUNT_FANOUT + ":" + ipAddress + ":" + window.getEnd())
                    .ruleId(Rules.IP_ACCOUNT_FANOUT)
                    .subjectType(Rules.SUBJECT_IP)
                    .subjectId(ipAddress)
                    // Deliberately null: the alert is about the address, not any one account.
                    .accountId(null)
                    .reason(String.format("%d distinct accounts paid from %s in %ds (threshold %d)",
                            distinctAccounts, ipAddress, (window.getEnd() - window.getStart()) / 1000, maxAccounts))
                    .triggerValue(distinctAccounts)
                    .triggerUnit(Rules.UNIT_ACCOUNTS)
                    .suppressionMillis(window.getEnd() - window.getStart())
                    .detailsJson(details.toString())
                    .eventTimeMillis(window.getEnd())
                    .detectedAtMillis(context.currentProcessingTime())
                    .build());
        }
    }
}
