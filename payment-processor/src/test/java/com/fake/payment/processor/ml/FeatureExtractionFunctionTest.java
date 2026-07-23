package com.fake.payment.processor.ml;

import com.fake.payment.common.CurrencyConverter;
import com.fake.payment.common.Payment;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.util.KeyedOneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FeatureExtractionFunctionTest {

    private FeatureExtractionFunction function() {
        return new FeatureExtractionFunction(
                CurrencyConverter.withDefaultRates(),
                0.3,               // alpha
                3,                 // warmup payments
                128, 8,            // ip/currency caps
                Duration.ofDays(30));
    }

    private KeyedOneInputStreamOperatorTestHarness<String, Payment, ScoredPayment> harness() throws Exception {
        return ProcessFunctionTestHarnesses.forKeyedProcessFunction(
                function(), Payment::getAccountId, Types.STRING);
    }

    private static Payment payment(String account, String amount, String currency, String ip, long ts) {
        return new Payment("txn-" + account + "-" + ts, account, new BigDecimal(amount), currency, ip, ts, "client");
    }

    /** Feeds a sequence, returns the features attached to each payment in order. */
    private List<RiskFeatures> run(Payment... payments) throws Exception {
        try (KeyedOneInputStreamOperatorTestHarness<String, Payment, ScoredPayment> h = harness()) {
            for (Payment p : payments) {
                h.processElement(p, p.getTimestamp());
            }
            return h.extractOutputValues().stream().map(ScoredPayment::features).toList();
        }
    }

    @Test
    void aBrandNewAccountIsNotWarmAndEverythingIsNovel() throws Exception {
        List<RiskFeatures> f = run(payment("A", "90", "USD", "1.1.1.1", 1000));
        assertFalse(f.get(0).isWarm(), "first-ever payment has no baseline");
        assertEquals(1.0, f.get(0).toVector()[3], "IP is new");
        assertEquals(1.0, f.get(0).toVector()[4], "currency is new");
        assertEquals(0.0, f.get(0).toVector()[0], "no baseline, so no amount z-score");
    }

    @Test
    void baselineWarmsUpAfterEnoughHistory() throws Exception {
        List<RiskFeatures> f = run(
                payment("A", "90", "USD", "1.1.1.1", 1000),
                payment("A", "110", "USD", "1.1.1.1", 2000),
                payment("A", "100", "USD", "1.1.1.1", 3000),
                payment("A", "105", "USD", "1.1.1.1", 4000));
        assertFalse(f.get(0).isWarm());
        assertFalse(f.get(2).isWarm(), "count 2 is still below the warmup of 3");
        assertTrue(f.get(3).isWarm(), "count 3 reaches the warmup threshold");
    }

    @Test
    void aKnownIpAndCurrencyAreNoLongerNovel() throws Exception {
        List<RiskFeatures> f = run(
                payment("A", "90", "USD", "1.1.1.1", 1000),
                payment("A", "110", "USD", "1.1.1.1", 2000));
        assertEquals(1.0, f.get(0).toVector()[3], "IP novel on first sight");
        assertEquals(0.0, f.get(1).toVector()[3], "same IP is no longer novel");
        assertEquals(0.0, f.get(1).toVector()[4], "same currency is no longer novel");
    }

    @Test
    void anAmountOutlierProducesLargeAmountFeatures() throws Exception {
        List<RiskFeatures> f = run(
                payment("A", "90", "USD", "1.1.1.1", 1000),
                payment("A", "110", "USD", "1.1.1.1", 2000),
                payment("A", "100", "USD", "1.1.1.1", 3000),
                payment("A", "105", "USD", "1.1.1.1", 4000),
                payment("A", "50000", "USD", "1.1.1.1", 5000));
        RiskFeatures outlier = f.get(4);
        assertTrue(outlier.isWarm());
        assertTrue(outlier.toVector()[0] > 2.0, "amount z-score should be large, was " + outlier.toVector()[0]);
        assertTrue(outlier.toVector()[1] > 3.0, "log amount ratio should be large, was " + outlier.toVector()[1]);
    }

    @Test
    void aNewIpIsFlaggedOnceTheAccountHasHistory() throws Exception {
        List<RiskFeatures> f = run(
                payment("A", "90", "USD", "1.1.1.1", 1000),
                payment("A", "110", "USD", "1.1.1.1", 2000),
                payment("A", "100", "USD", "2.2.2.2", 3000));
        assertEquals(1.0, f.get(2).toVector()[3], "a previously unseen IP is novel");
    }

    @Test
    void featuresAreScoredAgainstHistoryExcludingTheCurrentPayment() throws Exception {
        // The second identical payment must see a baseline of exactly one prior value, not two —
        // the current payment is folded in only after it is scored.
        List<RiskFeatures> f = run(
                payment("A", "100", "USD", "1.1.1.1", 1000),
                payment("A", "100", "USD", "1.1.1.1", 2000));
        assertEquals(0.0, f.get(1).toVector()[1], 1e-9, "same amount as the single prior payment: log ratio 0");
    }

    @Test
    void accountsAreIsolated() throws Exception {
        List<RiskFeatures> f = run(
                payment("A", "90", "USD", "1.1.1.1", 1000),
                payment("A", "110", "USD", "1.1.1.1", 2000),
                payment("A", "100", "USD", "1.1.1.1", 3000),
                payment("A", "105", "USD", "1.1.1.1", 4000),
                payment("B", "200", "EUR", "9.9.9.9", 5000));
        RiskFeatures bFirst = f.get(4);
        assertFalse(bFirst.isWarm(), "account B has its own empty history");
        assertEquals(1.0, bFirst.toVector()[3], "B's IP is novel to B regardless of A");
        assertEquals(1.0, bFirst.toVector()[4], "B's currency is novel to B");
    }
}
