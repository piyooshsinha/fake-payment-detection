package com.fake.payment.ingestion.service;

import com.fake.payment.common.Disposition;
import com.fake.payment.common.DispositionVerdict;
import com.fake.payment.ingestion.api.DispositionRequest;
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

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class DispositionPublishServiceTest {

    private static final Instant NOW = Instant.parse("2026-07-21T09:00:00Z");
    private static final String TOPIC = "alert-dispositions";

    @SuppressWarnings("unchecked")
    private final KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
    private final ObjectMapper objectMapper = new ObjectMapper();
    private final Clock clock = Clock.fixed(NOW, ZoneOffset.UTC);

    private DispositionPublishService service;

    @BeforeEach
    void setUp() {
        service = new DispositionPublishService(kafkaTemplate, objectMapper,
                new PublisherProperties("payments", TOPIC, 1_000), new SimpleMeterRegistry(), clock);
    }

    private void stubSuccess() {
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenAnswer(invocation -> {
            ProducerRecord<String, String> record = invocation.getArgument(0);
            RecordMetadata metadata = new RecordMetadata(new TopicPartition(TOPIC, 0), 0L, 0, 0L, 0, 0);
            return CompletableFuture.completedFuture(new SendResult<>(record, metadata));
        });
    }

    @SuppressWarnings("unchecked")
    private ProducerRecord<String, String> captured() {
        ArgumentCaptor<ProducerRecord<String, String>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        org.mockito.Mockito.verify(kafkaTemplate).send(captor.capture());
        return captor.getValue();
    }

    private static DispositionRequest request() {
        return new DispositionRequest("ML_RISK_SCORE:txn-9", "txn-9", DispositionVerdict.CONFIRMED_FRAUD, "card testing");
    }

    @Test
    void publishesToTheDispositionsTopicKeyedByAlertKey() throws Exception {
        stubSuccess();
        service.publish(request(), "acme-analyst");
        ProducerRecord<String, String> record = captured();
        assertEquals(TOPIC, record.topic());
        assertEquals("ML_RISK_SCORE:txn-9", record.key(), "keyed by alert so revisions stay ordered");
    }

    @Test
    void stampsTheAnalystAndDecisionTimeSoTheLabelIsAttributable() throws Exception {
        stubSuccess();
        service.publish(request(), "acme-analyst");
        Disposition sent = objectMapper.readValue(captured().value(), Disposition.class);
        assertEquals("acme-analyst", sent.getAnalyst());
        assertEquals(DispositionVerdict.CONFIRMED_FRAUD, sent.getVerdict());
        assertEquals(NOW.toEpochMilli(), sent.getDecidedAtMillis());
    }

    @Test
    void toleratesAnUnauthenticatedSubmitter() throws Exception {
        stubSuccess();
        service.publish(request(), null);
        Disposition sent = objectMapper.readValue(captured().value(), Disposition.class);
        org.junit.jupiter.api.Assertions.assertNull(sent.getAnalyst());
    }

    @Test
    void aBrokerFailureSurfacesRatherThanSilentlyDroppingTheLabel() {
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("broker down")));
        assertThrows(PaymentPublishException.class, () -> service.publish(request(), "acme"));
    }
}
