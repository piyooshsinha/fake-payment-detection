package com.fake.payment.ingestion.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * @param topic            Kafka topic payments are published to.
 * @param publishTimeoutMs how long a request blocks on the broker acknowledgement before the
 *                         caller is told the payment was not accepted.
 */
@ConfigurationProperties(prefix = "app.kafka")
public record PublisherProperties(String topic, long publishTimeoutMs) {

    public PublisherProperties {
        if (topic == null || topic.isBlank()) {
            throw new IllegalStateException("app.kafka.topic must be set");
        }
        if (publishTimeoutMs <= 0) {
            throw new IllegalStateException("app.kafka.publish-timeout-ms must be positive");
        }
    }
}
