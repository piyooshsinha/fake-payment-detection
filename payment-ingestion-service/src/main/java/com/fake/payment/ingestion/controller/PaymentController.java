package com.fake.payment.ingestion.controller;

import com.fake.payment.ingestion.api.PaymentRequest;
import com.fake.payment.ingestion.api.PaymentResponse;
import com.fake.payment.ingestion.security.AuthenticatedClient;
import com.fake.payment.ingestion.service.KafkaProducerService;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/payments")
public class PaymentController {

    private final KafkaProducerService producerService;

    public PaymentController(KafkaProducerService producerService) {
        this.producerService = producerService;
    }

    /**
     * Accepts a payment for fraud evaluation.
     *
     * <p>202 rather than 200: the payment is durably recorded by the time this returns, but
     * the fraud verdict is produced asynchronously by the stream processor.
     */
    @PostMapping
    public ResponseEntity<PaymentResponse> submitPayment(
            @Valid @RequestBody PaymentRequest request,
            // Set by ApiKeyAuthFilter; absent when authentication is disabled.
            @RequestAttribute(name = AuthenticatedClient.REQUEST_ATTRIBUTE, required = false) String clientId) {
        String transactionId = producerService.publish(request, clientId);
        return ResponseEntity.accepted().body(PaymentResponse.accepted(transactionId));
    }
}
