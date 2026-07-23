package com.fake.payment.ingestion.controller;

import com.fake.payment.ingestion.config.DomainConfig;
import com.fake.payment.ingestion.service.DispositionPublishService;
import com.fake.payment.ingestion.service.PaymentPublishException;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(DispositionController.class)
@Import(DomainConfig.class)
@TestPropertySource(properties = {
        "app.kafka.topic=payments",
        "app.kafka.dispositions-topic=alert-dispositions",
        "app.kafka.publish-timeout-ms=1000",
        "app.security.api-key-auth.enabled=false",
        "app.rate-limit.enabled=false",
        "app.rate-limit.requests-per-minute=600",
        "app.rate-limit.burst=100"
})
class DispositionControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private DispositionPublishService dispositionService;

    private org.springframework.test.web.servlet.ResultActions submit(String body) throws Exception {
        return mockMvc.perform(post("/api/v1/dispositions")
                .contentType(MediaType.APPLICATION_JSON)
                .content(body));
    }

    @Test
    void acceptsAValidVerdict() throws Exception {
        submit("""
                {"alertKey":"ML_RISK_SCORE:txn-9","verdict":"CONFIRMED_FRAUD","reason":"card testing"}""")
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.alertKey").value("ML_RISK_SCORE:txn-9"))
                .andExpect(jsonPath("$.status").value("RECORDED"));
    }

    @Test
    void rejectsAMissingAlertKey() throws Exception {
        submit("""
                {"verdict":"CONFIRMED_FRAUD"}""")
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.fieldErrors.alertKey").exists());
        verify(dispositionService, never()).publish(any(), any());
    }

    @Test
    void rejectsAMissingVerdict() throws Exception {
        submit("""
                {"alertKey":"ML_RISK_SCORE:txn-9"}""")
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.fieldErrors.verdict").exists());
    }

    @Test
    void rejectsAnUnknownVerdictValue() throws Exception {
        // An unrecognised enum value cannot be parsed into a label.
        submit("""
                {"alertKey":"ML_RISK_SCORE:txn-9","verdict":"MAYBE"}""")
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("MALFORMED_REQUEST"));
    }

    @Test
    void rejectsAMalformedAlertKey() throws Exception {
        submit("""
                {"alertKey":"has spaces and #","verdict":"LEGITIMATE"}""")
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.fieldErrors.alertKey").exists());
    }

    @Test
    void returnsServiceUnavailableWhenTheVerdictWasNotRecorded() throws Exception {
        doThrow(new PaymentPublishException("kafka down", new IllegalStateException()))
                .when(dispositionService).publish(any(), any());
        submit("""
                {"alertKey":"ML_RISK_SCORE:txn-9","verdict":"LEGITIMATE"}""")
                .andExpect(status().isServiceUnavailable())
                .andExpect(jsonPath("$.code").value("PAYMENT_NOT_RECORDED"));
    }
}
