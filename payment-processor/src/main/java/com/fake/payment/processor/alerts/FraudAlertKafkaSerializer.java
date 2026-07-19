package com.fake.payment.processor.alerts;

import com.fake.payment.processor.model.FraudAlert;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.serialization.SerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.nio.charset.StandardCharsets;

/**
 * Serialises alerts onto the alerts topic as JSON.
 *
 * <p>Keyed by subject so every alert about one account or address lands on the same partition
 * and is read in order — a consumer building a case file needs the sequence, not a shuffle.
 *
 * <p>Delivery is at-least-once, so consumers must treat {@code alertKey} as the idempotency
 * key exactly as the database does.
 */
public class FraudAlertKafkaSerializer implements KafkaRecordSerializationSchema<FraudAlert> {

    private static final long serialVersionUID = 1L;

    private final String topic;

    private transient ObjectMapper mapper;

    public FraudAlertKafkaSerializer(String topic) {
        this.topic = topic;
    }

    @Override
    public void open(SerializationSchema.InitializationContext context, KafkaSinkContext sinkContext) {
        mapper = new ObjectMapper();
    }

    @Override
    public ProducerRecord<byte[], byte[]> serialize(FraudAlert alert, KafkaSinkContext context, Long timestamp) {
        try {
            return new ProducerRecord<>(
                    topic,
                    null,
                    alert.getEventTimeMillis(),
                    alert.getSubjectId().getBytes(StandardCharsets.UTF_8),
                    mapper.writeValueAsBytes(alert));
        } catch (Exception e) {
            // Our own POJO failing to serialize is a bug, not bad input.
            throw new IllegalStateException("Failed to serialize alert " + alert.getAlertKey(), e);
        }
    }
}
