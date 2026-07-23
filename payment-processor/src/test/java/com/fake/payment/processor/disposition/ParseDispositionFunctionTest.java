package com.fake.payment.processor.disposition;

import com.fake.payment.common.Disposition;
import com.fake.payment.common.DispositionVerdict;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.streaming.util.ProcessFunctionTestHarnesses;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ParseDispositionFunctionTest {

    private record Result(List<Disposition> parsed, List<String> deadLettered) {
    }

    private Result run(String... records) throws Exception {
        try (OneInputStreamOperatorTestHarness<String, Disposition> h =
                     ProcessFunctionTestHarnesses.forProcessFunction(new ParseDispositionFunction())) {
            for (String r : records) {
                h.processElement(r, 1L);
            }
            List<String> dlq = h.getSideOutput(ParseDispositionFunction.DEAD_LETTER) == null
                    ? List.of()
                    : h.getSideOutput(ParseDispositionFunction.DEAD_LETTER).stream()
                    .map(StreamRecord::getValue).toList();
            return new Result(h.extractOutputValues(), dlq);
        }
    }

    @Test
    void parsesAValidVerdict() throws Exception {
        Result result = run("""
                {"alertKey":"ML_RISK_SCORE:txn-1","transactionId":"txn-1","verdict":"CONFIRMED_FRAUD",\
                "analyst":"acme","reason":"card testing","decidedAtMillis":1000}""");
        assertEquals(1, result.parsed().size());
        assertEquals("ML_RISK_SCORE:txn-1", result.parsed().get(0).getAlertKey());
        assertEquals(DispositionVerdict.CONFIRMED_FRAUD, result.parsed().get(0).getVerdict());
        assertTrue(result.deadLettered().isEmpty());
    }

    @Test
    void malformedJsonIsDeadLetteredRatherThanCrashing() throws Exception {
        Result result = run("{not json");
        assertTrue(result.parsed().isEmpty());
        assertEquals(1, result.deadLettered().size());
        assertTrue(result.deadLettered().get(0).contains("UNPARSEABLE"), result.deadLettered().get(0));
    }

    @Test
    void anUnknownVerdictValueIsDeadLettered() throws Exception {
        Result result = run("""
                {"alertKey":"a","verdict":"MAYBE_FRAUD"}""");
        assertTrue(result.parsed().isEmpty());
        assertEquals(1, result.deadLettered().size());
    }

    @Test
    void aMissingAlertKeyIsDeadLettered() throws Exception {
        Result result = run("""
                {"verdict":"LEGITIMATE"}""");
        assertTrue(result.parsed().isEmpty());
        assertTrue(result.deadLettered().get(0).contains("alertKey"), result.deadLettered().get(0));
    }

    @Test
    void aMissingVerdictIsDeadLettered() throws Exception {
        Result result = run("""
                {"alertKey":"ML_RISK_SCORE:txn-1"}""");
        assertTrue(result.parsed().isEmpty());
        assertTrue(result.deadLettered().get(0).contains("verdict"), result.deadLettered().get(0));
    }

    @Test
    void oneBadVerdictDoesNotStopTheGoodOnesAroundIt() throws Exception {
        Result result = run(
                """
                {"alertKey":"a","verdict":"LEGITIMATE"}""",
                "garbage",
                """
                {"alertKey":"b","verdict":"CONFIRMED_FRAUD"}""");
        assertEquals(2, result.parsed().size());
        assertEquals(1, result.deadLettered().size());
    }
}
