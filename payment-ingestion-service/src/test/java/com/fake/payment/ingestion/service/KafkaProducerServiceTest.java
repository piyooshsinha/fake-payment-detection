package com.fake.payment.ingestion.service;

import com.fake.payment.common.Payment;
import com.fake.payment.ingestion.api.PaymentRequest;
import com.fake.payment.ingestion.config.PublisherProperties;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.math.BigDecimal;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class KafkaProducerServiceTest {

    private static final Instant NOW = Instant.parse("2026-07-19T12:00:00Z");
    private static final String TOPIC = "payments";
    private static final String CLIENT = "acme-payments";

    @SuppressWarnings("unchecked")
    private final KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
    private final Clock clock = Clock.fixed(NOW, ZoneOffset.UTC);

    private KafkaProducerService service;

    @BeforeEach
    void setUp() {
        service = newService(1_000);
    }

    private KafkaProducerService newService(long timeoutMs) {
        return new KafkaProducerService(
                kafkaTemplate,
                new ObjectMapper(),
                new PublisherProperties(TOPIC, "alert-dispositions", timeoutMs),
                new SimpleMeterRegistry(),
                clock);
    }

    private void stubSuccess() {
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenAnswer(invocation -> {
            ProducerRecord<String, String> record = invocation.getArgument(0);
            RecordMetadata metadata = new RecordMetadata(new TopicPartition(TOPIC, 0), 0L, 0, 0L, 0, 0);
            return CompletableFuture.completedFuture(new SendResult<>(record, metadata));
        });
    }

    private ProducerRecord<String, String> capturedRecord() {
        @SuppressWarnings("unchecked")
        ArgumentCaptor<ProducerRecord<String, String>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        org.mockito.Mockito.verify(kafkaTemplate).send(captor.capture());
        return captor.getValue();
    }

    private PaymentRequest request(String transactionId, Long timestamp) {
        return new PaymentRequest(transactionId, "user123", new BigDecimal("150.00"), "usd", "192.168.1.1", timestamp);
    }

    @Test
    void generatesTransactionIdWhenCallerOmitsIt() {
        stubSuccess();
        String id = service.publish(request(null, null), CLIENT);
        assertNotNull(id);
        assertTrue(id.length() > 10, "expected a generated UUID, got " + id);
    }

    @Test
    void preservesCallerSuppliedTransactionIdForIdempotentRetries() {
        stubSuccess();
        assertEquals("txn-abc", service.publish(request("txn-abc", null), CLIENT));
    }

    @Test
    void partitionsByAccountSoPerAccountOrderingHolds() {
        stubSuccess();
        service.publish(request(null, null), CLIENT);
        assertEquals("user123", capturedRecord().key());
    }

    @Test
    void stampsEventTimeFromClockWhenCallerOmitsTimestamp() throws Exception {
        stubSuccess();
        service.publish(request(null, null), CLIENT);
        ProducerRecord<String, String> record = capturedRecord();
        assertEquals(NOW.toEpochMilli(), record.timestamp());

        Payment sent = new ObjectMapper().readValue(record.value(), Payment.class);
        assertEquals(NOW.toEpochMilli(), sent.getTimestamp());
    }

    @Test
    void stampsTheSubmittingClientSoAlertsCanBeTracedBackToIt() throws Exception {
        stubSuccess();
        service.publish(request(null, null), CLIENT);
        Payment sent = new ObjectMapper().readValue(capturedRecord().value(), Payment.class);
        assertEquals(CLIENT, sent.getSourceClientId());
    }

    @Test
    void toleratesAnUnauthenticatedCaller() throws Exception {
        // Authentication can be disabled when a gateway already handles it.
        stubSuccess();
        assertNotNull(service.publish(request(null, null), null));
    }

    @Test
    void normalisesCurrencyCase() throws Exception {
        stubSuccess();
        service.publish(request(null, null), CLIENT);
        Payment sent = new ObjectMapper().readValue(capturedRecord().value(), Payment.class);
        assertEquals("USD", sent.getCurrency());
    }

    @Test
    void preservesAmountPrecision() throws Exception {
        stubSuccess();
        service.publish(new PaymentRequest(null, "user123", new BigDecimal("10000.01"), "USD", null, null), CLIENT);
        Payment sent = new ObjectMapper().readValue(capturedRecord().value(), Payment.class);
        assertEquals(0, new BigDecimal("10000.01").compareTo(sent.getAmount()));
    }

    @Test
    void rejectsTimestampFarInTheFuture() {
        // A future timestamp would drag the processor's watermark forward and cause genuine
        // payments arriving afterwards to be dropped as late.
        Long future = NOW.plus(Duration.ofHours(1)).toEpochMilli();
        InvalidPaymentException e =
                assertThrows(InvalidPaymentException.class, () -> service.publish(request(null, future), CLIENT));
        assertEquals("timestamp", e.getField());
    }

    @Test
    void rejectsTimestampFarInThePast() {
        Long ancient = NOW.minus(Duration.ofDays(3)).toEpochMilli();
        assertThrows(InvalidPaymentException.class, () -> service.publish(request(null, ancient), CLIENT));
    }

    @Test
    void acceptsTimestampWithinTolerableSkew() {
        stubSuccess();
        Long slightlyAhead = NOW.plus(Duration.ofMinutes(1)).toEpochMilli();
        assertNotNull(service.publish(request(null, slightlyAhead), CLIENT));
    }

    @Test
    void brokerRejectionSurfacesAsPublishFailureRatherThanSuccess() {
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("broker down")));
        assertThrows(PaymentPublishException.class, () -> service.publish(request(null, null), CLIENT));
    }

    @Test
    void unacknowledgedSendTimesOutRatherThanReportingSuccess() {
        // The original bug: send() is async, so discarding the future reports success while
        // the payment is still sitting in the producer accumulator.
        service = newService(50);
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(new CompletableFuture<>());
        assertThrows(PaymentPublishException.class, () -> service.publish(request(null, null), CLIENT));
    }
}
