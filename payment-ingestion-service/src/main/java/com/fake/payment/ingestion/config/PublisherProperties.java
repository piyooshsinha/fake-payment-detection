package com.fake.payment.ingestion.config;

import com.fake.payment.common.Topics;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * @param topic             Kafka topic payments are published to.
 * @param dispositionsTopic Kafka topic analyst verdicts are published to.
 * @param publishTimeoutMs  how long a request blocks on the broker acknowledgement before the
 *                          caller is told the write was not accepted.
 */
@ConfigurationProperties(prefix = "app.kafka")
public record PublisherProperties(String topic, String dispositionsTopic, long publishTimeoutMs) {

    public PublisherProperties {
        if (topic == null || topic.isBlank()) {
            throw new IllegalStateException("app.kafka.topic must be set");
        }
        if (dispositionsTopic == null || dispositionsTopic.isBlank()) {
            dispositionsTopic = Topics.ALERT_DISPOSITIONS;
        }
        if (publishTimeoutMs <= 0) {
            throw new IllegalStateException("app.kafka.publish-timeout-ms must be positive");
        }
    }
}
