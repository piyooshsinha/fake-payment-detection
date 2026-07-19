package com.fake.payment.processor.parse;

import com.fake.payment.common.CurrencyConverter;
import com.fake.payment.common.Payment;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ParsePaymentFunctionTest {

    private static final String VALID = """
            {"transactionId":"txn-1","accountId":"user1","amount":150.00,"currency":"USD",\
            "ipAddress":"192.168.1.1","timestamp":1000}""";

    private OneInputStreamOperatorTestHarness<String, Payment> harness() throws Exception {
        return ProcessFunctionTestHarnesses.forProcessFunction(
                new ParsePaymentFunction(CurrencyConverter.withDefaultRates()));
    }

    private record Result(List<Payment> parsed, List<String> deadLettered) {
    }

    private Result run(String... records) throws Exception {
        try (OneInputStreamOperatorTestHarness<String, Payment> harness = harness()) {
            for (String record : records) {
                harness.processElement(record, 1L);
            }
            List<String> dlq = harness.getSideOutput(ParsePaymentFunction.DEAD_LETTER) == null
                    ? List.of()
                    : harness.getSideOutput(ParsePaymentFunction.DEAD_LETTER).stream()
                    .map(StreamRecord::getValue).toList();
            return new Result(harness.extractOutputValues(), dlq);
        }
    }

    @Test
    void parsesAValidPayment() throws Exception {
        Result result = run(VALID);
        assertEquals(1, result.parsed().size());
        assertEquals("user1", result.parsed().get(0).getAccountId());
        assertEquals(0, new java.math.BigDecimal("150.00").compareTo(result.parsed().get(0).getAmount()));
        assertTrue(result.deadLettered().isEmpty());
    }

    @Test
    void malformedJsonIsDeadLetteredRatherThanCrashingTheJob() throws Exception {
        // The original code threw here, which crash-looped the job forever on one bad record.
        Result result = run("{not json at all");
        assertTrue(result.parsed().isEmpty());
        assertEquals(1, result.deadLettered().size());
        assertTrue(result.deadLettered().get(0).contains("UNPARSEABLE"), result.deadLettered().get(0));
    }

    @Test
    void oneBadRecordDoesNotStopTheOnesAroundIt() throws Exception {
        Result result = run(VALID, "garbage", VALID);
        assertEquals(2, result.parsed().size());
        assertEquals(1, result.deadLettered().size());
    }

    @Test
    void unsupportedCurrencyIsDeadLetteredRatherThanAssumedToBeUsd() throws Exception {
        Result result = run("""
                {"transactionId":"t","accountId":"u","amount":10,"currency":"XYZ","timestamp":1000}""");
        assertTrue(result.parsed().isEmpty());
        assertTrue(result.deadLettered().get(0).contains("unsupported currency"), result.deadLettered().get(0));
    }

    @Test
    void missingAccountIdIsDeadLettered() throws Exception {
        Result result = run("""
                {"transactionId":"t","amount":10,"currency":"USD","timestamp":1000}""");
        assertTrue(result.parsed().isEmpty());
        assertTrue(result.deadLettered().get(0).contains("accountId"), result.deadLettered().get(0));
    }

    @Test
    void nonPositiveAmountIsDeadLettered() throws Exception {
        Result result = run("""
                {"transactionId":"t","accountId":"u","amount":-1,"currency":"USD","timestamp":1000}""");
        assertTrue(result.parsed().isEmpty());
        assertTrue(result.deadLettered().get(0).contains("amount"), result.deadLettered().get(0));
    }

    @Test
    void missingTimestampIsDeadLetteredBecauseEventTimeCannotBeGuessed() throws Exception {
        Result result = run("""
                {"transactionId":"t","accountId":"u","amount":10,"currency":"USD"}""");
        assertTrue(result.parsed().isEmpty());
        assertTrue(result.deadLettered().get(0).contains("timestamp"), result.deadLettered().get(0));
    }

    @Test
    void unknownFieldsAreToleratedSoProducersCanAddThemWithoutBreakingUs() throws Exception {
        Result result = run("""
                {"transactionId":"t","accountId":"u","amount":10,"currency":"USD","timestamp":1000,\
                "somethingNew":"value"}""");
        assertEquals(1, result.parsed().size());
    }

    @Test
    void deadLetterEnvelopeCarriesTheOriginalPayloadForReplay() throws Exception {
        Result result = run("garbage-payload");
        assertTrue(result.deadLettered().get(0).contains("garbage-payload"), result.deadLettered().get(0));
    }
}
