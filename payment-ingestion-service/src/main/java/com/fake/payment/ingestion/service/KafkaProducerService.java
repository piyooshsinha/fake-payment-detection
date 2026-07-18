package com.fake.payment.ingestion.service;

import com.fake.payment.ingestion.model.Payment;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class KafkaProducerService {

    private static final String TOPIC = "payments";

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private ObjectMapper objectMapper;

    public void sendPayment(Payment payment) {
        try {
            if (payment.getTimestamp() == 0) {
                payment.setTimestamp(System.currentTimeMillis());
            }
            String payload = objectMapper.writeValueAsString(payment);
            kafkaTemplate.send(TOPIC, payment.getAccountId(), payload);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Failed to serialize payment", e);
        }
    }
}
