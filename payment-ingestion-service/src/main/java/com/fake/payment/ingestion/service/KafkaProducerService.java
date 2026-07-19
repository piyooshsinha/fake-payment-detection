package com.fake.payment.ingestion.service;

import com.fake.payment.common.Payment;
import com.fake.payment.ingestion.api.PaymentRequest;
import com.fake.payment.ingestion.config.PublisherProperties;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Publishes payments to Kafka and does not return until the broker has acknowledged them.
 *
 * <p>The blocking wait is deliberate. {@code KafkaTemplate.send} is asynchronous, so a
 * fire-and-forget call returns success while the broker is unreachable and the payment is
 * still sitting in the producer's accumulator — the caller is told the payment was accepted
 * and no fraud rule ever sees it. For a payments API, holding the request open until the
 * write is durable is the cheaper trade.
 */
@Service
public class KafkaProducerService {

    private static final Logger log = LoggerFactory.getLogger(KafkaProducerService.class);

    /**
     * Event time bounds. A timestamp far in the future would drag the processor's watermark
     * forward and cause genuine payments arriving afterwards to be discarded as late; one far
     * in the past arrives behind the watermark and is discarded itself. Both are rejected here
     * rather than silently corrupting the windows.
     */
    private static final Duration MAX_CLOCK_SKEW = Duration.ofMinutes(5);
    private static final Duration MAX_BACKDATING = Duration.ofDays(1);

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final PublisherProperties properties;
    private final Clock clock;
    private final Counter publishedCounter;
    private final Counter failedCounter;

    public KafkaProducerService(KafkaTemplate<String, String> kafkaTemplate,
                                ObjectMapper objectMapper,
                                PublisherProperties properties,
                                MeterRegistry meterRegistry,
                                Clock clock) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.properties = properties;
        this.clock = clock;
        this.publishedCounter = Counter.builder("payments.published")
                .description("Payments durably acknowledged by Kafka").register(meterRegistry);
        this.failedCounter = Counter.builder("payments.publish.failed")
                .description("Payments rejected because Kafka did not acknowledge them").register(meterRegistry);
    }

    /**
     * @param sourceClientId the authenticated caller, or null when auth is disabled.
     * @return the transaction id the payment was recorded under.
     * @throws InvalidPaymentException if the event timestamp is outside the accepted window.
     * @throws PaymentPublishException if the payment was not durably written.
     */
    public String publish(PaymentRequest request, String sourceClientId) {
        Payment payment = toPayment(request, sourceClientId);
        String payload = serialize(payment);

        ProducerRecord<String, String> record = new ProducerRecord<>(
                properties.topic(),
                null,
                payment.getTimestamp(),
                // Partition by account so every payment for an account lands on one partition:
                // the velocity rule's per-key windows are only meaningful if ordering holds.
                payment.getAccountId(),
                payload);

        try {
            SendResult<String, String> result =
                    kafkaTemplate.send(record).get(properties.publishTimeoutMs(), TimeUnit.MILLISECONDS);
            publishedCounter.increment();
            log.debug("Published payment {} to {}-{}@{}", payment.getTransactionId(),
                    result.getRecordMetadata().topic(),
                    result.getRecordMetadata().partition(),
                    result.getRecordMetadata().offset());
            return payment.getTransactionId();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            failedCounter.increment();
            throw new PaymentPublishException("Interrupted while publishing payment", e);
        } catch (ExecutionException e) {
            failedCounter.increment();
            log.error("Kafka rejected payment {}", payment.getTransactionId(), e.getCause());
            throw new PaymentPublishException("Kafka did not accept the payment", e.getCause());
        } catch (TimeoutException e) {
            failedCounter.increment();
            log.error("Timed out after {}ms publishing payment {}",
                    properties.publishTimeoutMs(), payment.getTransactionId(), e);
            throw new PaymentPublishException("Timed out waiting for Kafka acknowledgement", e);
        }
    }

    private Payment toPayment(PaymentRequest request, String sourceClientId) {
        long now = clock.millis();
        long eventTime = request.timestamp() == null ? now : request.timestamp();

        if (eventTime > now + MAX_CLOCK_SKEW.toMillis()) {
            throw new InvalidPaymentException("timestamp",
                    "is more than " + MAX_CLOCK_SKEW.toMinutes() + " minutes in the future");
        }
        if (eventTime < now - MAX_BACKDATING.toMillis()) {
            throw new InvalidPaymentException("timestamp",
                    "is more than " + MAX_BACKDATING.toDays() + " day(s) in the past");
        }

        String transactionId = (request.transactionId() == null || request.transactionId().isBlank())
                ? UUID.randomUUID().toString()
                : request.transactionId();

        return new Payment(
                transactionId,
                request.accountId(),
                request.amount(),
                request.currency().trim().toUpperCase(java.util.Locale.ROOT),
                request.ipAddress(),
                eventTime,
                sourceClientId);
    }

    private String serialize(Payment payment) {
        try {
            return objectMapper.writeValueAsString(payment);
        } catch (JsonProcessingException e) {
            // Not a caller error: the payload is our own validated POJO.
            throw new IllegalStateException("Failed to serialize payment " + payment.getTransactionId(), e);
        }
    }
}
