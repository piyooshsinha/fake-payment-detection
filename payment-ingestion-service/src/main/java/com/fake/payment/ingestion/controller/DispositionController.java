package com.fake.payment.ingestion.controller;

import com.fake.payment.ingestion.api.DispositionRequest;
import com.fake.payment.ingestion.api.DispositionResponse;
import com.fake.payment.ingestion.security.AuthenticatedClient;
import com.fake.payment.ingestion.service.DispositionPublishService;
import jakarta.validation.Valid;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestAttribute;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Records analyst verdicts on alerts — the entry point for the labels that make a supervised
 * model possible.
 *
 * <p>Lives in the ingestion service because it already has authentication, validation, and a
 * durable Kafka path; a verdict is just another authenticated, validated write. The
 * authenticated client is stamped on as the analyst, so every label is attributable — a label
 * of unknown provenance is one you cannot trust enough to train on.
 */
@RestController
@RequestMapping("/api/v1/dispositions")
public class DispositionController {

    private final DispositionPublishService dispositionService;

    public DispositionController(DispositionPublishService dispositionService) {
        this.dispositionService = dispositionService;
    }

    @PostMapping
    public ResponseEntity<DispositionResponse> submit(
            @Valid @RequestBody DispositionRequest request,
            @RequestAttribute(name = AuthenticatedClient.REQUEST_ATTRIBUTE, required = false) String analyst) {
        dispositionService.publish(request, analyst);
        return ResponseEntity.accepted().body(DispositionResponse.recorded(request.alertKey()));
    }
}
