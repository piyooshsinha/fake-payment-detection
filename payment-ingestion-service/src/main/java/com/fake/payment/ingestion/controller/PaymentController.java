package com.fake.payment.ingestion.controller;

import com.fake.payment.ingestion.model.Payment;
import com.fake.payment.ingestion.service.KafkaProducerService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
@RequestMapping("/api/v1/payments")
public class PaymentController {

    @Autowired
    private KafkaProducerService producerService;

    @PostMapping
    public ResponseEntity<String> submitPayment(@RequestBody Payment payment) {
        if (payment.getTransactionId() == null || payment.getTransactionId().isEmpty()) {
            payment.setTransactionId(UUID.randomUUID().toString());
        }
        producerService.sendPayment(payment);
        return ResponseEntity.ok("Payment submitted for processing.");
    }
}
