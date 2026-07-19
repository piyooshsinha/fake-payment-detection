package com.fake.payment.processor.rules;

import com.fake.payment.common.CurrencyConverter;
import com.fake.payment.common.Payment;
import com.fake.payment.processor.model.FraudAlert;
import com.fake.payment.processor.model.Rules;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AmountRuleTest {

    private static final BigDecimal THRESHOLD = new BigDecimal("10000");

    private List<FraudAlert> run(Payment... payments) throws Exception {
        try (OneInputStreamOperatorTestHarness<Payment, FraudAlert> harness =
                     ProcessFunctionTestHarnesses.forProcessFunction(
                             new AmountRule(THRESHOLD, CurrencyConverter.withDefaultRates(),
                                     ExemptionPolicy.none()))) {
            for (Payment payment : payments) {
                harness.processElement(payment, payment.getTimestamp());
            }
            return harness.extractOutputValues();
        }
    }

    private List<FraudAlert> runWith(ExemptionPolicy policy, Payment... payments) throws Exception {
        try (OneInputStreamOperatorTestHarness<Payment, FraudAlert> harness =
                     ProcessFunctionTestHarnesses.forProcessFunction(
                             new AmountRule(THRESHOLD, CurrencyConverter.withDefaultRates(), policy))) {
            for (Payment payment : payments) {
                harness.processElement(payment, payment.getTimestamp());
            }
            return harness.extractOutputValues();
        }
    }

    private static Payment payment(String amount, String currency) {
        return new Payment("txn-" + amount + currency, "user1", new BigDecimal(amount), currency,
                "192.168.1.1", 1_000L, "acme-payments");
    }

    @Test
    void flagsAPaymentOverTheThreshold() throws Exception {
        List<FraudAlert> alerts = run(payment("25000", "USD"));
        assertEquals(1, alerts.size());
        assertEquals(Rules.AMOUNT_THRESHOLD, alerts.get(0).getRuleId());
        assertEquals("user1", alerts.get(0).getAccountId());
        assertEquals("txn-25000USD", alerts.get(0).getTransactionId());
    }

    @Test
    void ignoresAPaymentUnderTheThreshold() throws Exception {
        assertEquals(List.of(), run(payment("150", "USD")));
    }

    @Test
    void thresholdIsExclusive() throws Exception {
        assertEquals(List.of(), run(payment("10000", "USD")));
        assertEquals(1, run(payment("10000.01", "USD")).size());
    }

    @Test
    void doesNotFlagAYenAmountThatOnlyLooksLarge() throws Exception {
        // ¥10,001 is about $67. Comparing the raw amount against a dollar threshold — the
        // original behaviour — flagged this as fraud.
        assertEquals(List.of(), run(payment("10001", "JPY")));
    }

    @Test
    void flagsAYenAmountThatIsGenuinelyLarge() throws Exception {
        List<FraudAlert> alerts = run(payment("3000000", "JPY"));
        assertEquals(1, alerts.size());
        assertTrue(alerts.get(0).getTriggerValue() > 10_000,
                "trigger value should be the converted amount, got " + alerts.get(0).getTriggerValue());
        assertEquals(Rules.UNIT_BASE_CURRENCY, alerts.get(0).getTriggerUnit());
    }

    @Test
    void recordsTheOriginalCurrencyInTheAlertDetails() throws Exception {
        FraudAlert alert = run(payment("3000000", "JPY")).get(0);
        assertTrue(alert.getDetailsJson().contains("\"currency\":\"JPY\""), alert.getDetailsJson());
        assertTrue(alert.getDetailsJson().contains("amountBaseCurrency"), alert.getDetailsJson());
    }

    @Test
    void alertKeyIsStableForTheSameTransactionSoReplaysDeduplicate() throws Exception {
        List<FraudAlert> first = run(payment("25000", "USD"));
        List<FraudAlert> replay = run(payment("25000", "USD"));
        assertEquals(first.get(0).getAlertKey(), replay.get(0).getAlertKey());
    }

    @Test
    void perTransactionAlertsAreNotSuppressed() throws Exception {
        assertEquals(0, run(payment("25000", "USD")).get(0).getSuppressionMillis());
    }

    @Test
    void recordsWhichClientSubmittedThePayment() throws Exception {
        FraudAlert alert = run(payment("25000", "USD")).get(0);
        assertTrue(alert.getDetailsJson().contains("acme-payments"), alert.getDetailsJson());
    }

    @Test
    void skipsAnExemptedAccount() throws Exception {
        // A payroll account moving six figures is not news.
        ExemptionPolicy policy = ExemptionPolicy.builder()
                .exempt(Rules.AMOUNT_THRESHOLD, Rules.SUBJECT_ACCOUNT, "user1")
                .build();
        assertEquals(List.of(), runWith(policy, payment("25000", "USD")));
    }

    @Test
    void anExemptionForAnotherRuleDoesNotApplyHere() throws Exception {
        ExemptionPolicy policy = ExemptionPolicy.builder()
                .exempt(Rules.ACCOUNT_VELOCITY, Rules.SUBJECT_ACCOUNT, "user1")
                .build();
        assertEquals(1, runWith(policy, payment("25000", "USD")).size());
    }
}
