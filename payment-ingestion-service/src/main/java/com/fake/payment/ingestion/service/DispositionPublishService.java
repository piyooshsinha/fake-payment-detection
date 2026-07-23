package com.fake.payment.ingestion.service;

import com.fake.payment.common.Disposition;
import com.fake.payment.ingestion.api.DispositionRequest;
import com.fake.payment.ingestion.config.PublisherProperties;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Publishes analyst verdicts to the dispositions topic, blocking until the broker acknowledges.
 *
 * <p>Same durability discipline as {@link KafkaProducerService}: a verdict the analyst was told
 * we recorded but that never reached Kafka is a training label silently dropped, and the model
 * would be trained on a quietly incomplete picture. Keyed by alert key so a revised verdict for
 * the same alert lands on the same partition, preserving the order the processor's upsert relies
 * on.
 */
@Service
public class DispositionPublishService {

    private static final Logger log = LoggerFactory.getLogger(DispositionPublishService.class);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final PublisherProperties properties;
    private final Clock clock;
    private final Counter recordedCounter;
    private final Counter failedCounter;

    public DispositionPublishService(KafkaTemplate<String, String> kafkaTemplate,
                                     ObjectMapper objectMapper,
                                     PublisherProperties properties,
                                     MeterRegistry meterRegistry,
                                     Clock clock) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.properties = properties;
        this.clock = clock;
        this.recordedCounter = Counter.builder("dispositions.recorded")
                .description("Analyst verdicts durably acknowledged by Kafka").register(meterRegistry);
        this.failedCounter = Counter.builder("dispositions.publish.failed")
                .description("Verdicts rejected because Kafka did not acknowledge them").register(meterRegistry);
    }

    /**
     * @param analyst the authenticated client submitting the verdict, or null if auth is off.
     * @throws PaymentPublishException if the verdict was not durably written.
     */
    public void publish(DispositionRequest request, String analyst) {
        Disposition disposition = new Disposition(
                request.alertKey(),
                (request.transactionId() == null || request.transactionId().isBlank())
                        ? null : request.transactionId(),
                request.verdict(),
                request.reason(),
                analyst,
                clock.millis());

        String payload = serialize(disposition);
        ProducerRecord<String, String> record = new ProducerRecord<>(
                properties.dispositionsTopic(), disposition.getAlertKey(), payload);

        try {
            kafkaTemplate.send(record).get(properties.publishTimeoutMs(), TimeUnit.MILLISECONDS);
            recordedCounter.increment();
            log.debug("Recorded {} verdict for alert {}", disposition.getVerdict(), disposition.getAlertKey());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            failedCounter.increment();
            throw new PaymentPublishException("Interrupted while publishing disposition", e);
        } catch (ExecutionException e) {
            failedCounter.increment();
            log.error("Kafka rejected disposition for alert {}", disposition.getAlertKey(), e.getCause());
            throw new PaymentPublishException("Kafka did not accept the disposition", e.getCause());
        } catch (TimeoutException e) {
            failedCounter.increment();
            log.error("Timed out publishing disposition for alert {}", disposition.getAlertKey(), e);
            throw new PaymentPublishException("Timed out waiting for Kafka acknowledgement", e);
        }
    }

    private String serialize(Disposition disposition) {
        try {
            return objectMapper.writeValueAsString(disposition);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize disposition " + disposition.getAlertKey(), e);
        }
    }
}
