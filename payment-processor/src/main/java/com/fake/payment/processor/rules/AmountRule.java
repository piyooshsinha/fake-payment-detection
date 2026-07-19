package com.fake.payment.processor.rules;

import com.fake.payment.common.CurrencyConverter;
import com.fake.payment.common.Payment;
import com.fake.payment.processor.model.FraudAlert;
import com.fake.payment.processor.model.Rules;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;

import java.math.BigDecimal;

/**
 * Flags any single payment worth more than the threshold once converted to the base currency.
 *
 * <p>Converting first is the whole point: comparing the raw {@code amount} against a dollar
 * threshold flags ¥10,001 (about $67) as fraud while letting a genuinely large payment in a
 * strong currency through unremarked.
 */
public class AmountRule extends ProcessFunction<Payment, FraudAlert> {

    private static final long serialVersionUID = 1L;

    private final BigDecimal thresholdBaseCurrency;
    private final CurrencyConverter converter;
    private final ExemptionPolicy exemptions;

    private transient ObjectMapper mapper;

    public AmountRule(BigDecimal thresholdBaseCurrency, CurrencyConverter converter, ExemptionPolicy exemptions) {
        this.thresholdBaseCurrency = thresholdBaseCurrency;
        this.converter = converter;
        this.exemptions = exemptions;
    }

    @Override
    public void open(Configuration parameters) {
        mapper = new ObjectMapper();
    }

    @Override
    public void processElement(Payment payment, Context ctx, Collector<FraudAlert> out) {
        if (exemptions.isExempt(Rules.AMOUNT_THRESHOLD, Rules.SUBJECT_ACCOUNT, payment.getAccountId())) {
            return;
        }

        // Currency support is checked upstream in ParsePaymentFunction; anything unsupported
        // has already gone to the dead-letter topic and never reaches here.
        BigDecimal amountInBase = converter.toBaseCurrency(payment.getAmount(), payment.getCurrency());
        if (amountInBase.compareTo(thresholdBaseCurrency) <= 0) {
            return;
        }

        ObjectNode details = mapper.createObjectNode();
        details.put("amountOriginal", payment.getAmount());
        details.put("currency", payment.getCurrency());
        details.put("amountBaseCurrency", amountInBase);
        details.put("thresholdBaseCurrency", thresholdBaseCurrency);
        // First question asked about any alert: which system sent this?
        details.put("sourceClientId", payment.getSourceClientId());

        out.collect(FraudAlert.builder()
                // One alert per transaction: replaying the same transaction cannot duplicate it.
                .alertKey(Rules.AMOUNT_THRESHOLD + ":" + payment.getTransactionId())
                .ruleId(Rules.AMOUNT_THRESHOLD)
                .subjectType(Rules.SUBJECT_ACCOUNT)
                .subjectId(payment.getAccountId())
                .accountId(payment.getAccountId())
                .transactionId(payment.getTransactionId())
                .reason(String.format("Single payment of %s %s (%s %s) exceeds the %s %s threshold",
                        payment.getAmount(), payment.getCurrency(),
                        amountInBase, CurrencyConverter.BASE_CURRENCY,
                        thresholdBaseCurrency, CurrencyConverter.BASE_CURRENCY))
                .triggerValue(amountInBase.doubleValue())
                .triggerUnit(Rules.UNIT_BASE_CURRENCY)
                // No suppression: each oversized payment is its own finding, and the alert key
                // already makes a replay of the same transaction a no-op.
                .suppressionMillis(0)
                .detailsJson(details.toString())
                .eventTimeMillis(payment.getTimestamp())
                .detectedAtMillis(ctx.timerService().currentProcessingTime())
                .build());
    }
}
