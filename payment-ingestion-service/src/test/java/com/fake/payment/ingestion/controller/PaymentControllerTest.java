package com.fake.payment.ingestion.controller;

import com.fake.payment.ingestion.config.DomainConfig;
import com.fake.payment.ingestion.service.InvalidPaymentException;
import com.fake.payment.ingestion.service.KafkaProducerService;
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
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(PaymentController.class)
// DomainConfig supplies the CurrencyConverter the currency validator depends on; the
// @RestControllerAdvice is picked up by the slice automatically.
@Import(DomainConfig.class)
@TestPropertySource(properties = {
        "app.kafka.topic=payments",
        "app.kafka.publish-timeout-ms=1000",
        // Filters are registered in WebFilterConfig, which this slice does not load; disabled
        // here as well so the intent of the slice is explicit.
        "app.security.api-key-auth.enabled=false",
        "app.rate-limit.enabled=false",
        "app.rate-limit.requests-per-minute=600",
        "app.rate-limit.burst=100"
})
class PaymentControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private KafkaProducerService producerService;

    private static final String VALID = """
            {"accountId":"user123","amount":150.00,"currency":"USD","ipAddress":"192.168.1.1"}""";

    private org.springframework.test.web.servlet.ResultActions postPayment(String body) throws Exception {
        return mockMvc.perform(post("/api/v1/payments")
                .contentType(MediaType.APPLICATION_JSON)
                .content(body));
    }

    @Test
    void acceptsValidPaymentAndReturnsTheTransactionId() throws Exception {
        when(producerService.publish(any(), any())).thenReturn("txn-1");
        postPayment(VALID)
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.transactionId").value("txn-1"))
                .andExpect(jsonPath("$.status").value("ACCEPTED"));
    }

    @Test
    void rejectsMissingAccountId() throws Exception {
        postPayment("""
                {"amount":150.00,"currency":"USD"}""")
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("VALIDATION_FAILED"))
                .andExpect(jsonPath("$.fieldErrors.accountId").exists());
        verify(producerService, never()).publish(any(), any());
    }

    @Test
    void rejectsNegativeAmount() throws Exception {
        postPayment("""
                {"accountId":"user123","amount":-5.00,"currency":"USD"}""")
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.fieldErrors.amount").exists());
    }

    @Test
    void rejectsZeroAmount() throws Exception {
        postPayment("""
                {"accountId":"user123","amount":0,"currency":"USD"}""")
                .andExpect(status().isBadRequest());
    }

    @Test
    void rejectsSubCentPrecision() throws Exception {
        postPayment("""
                {"accountId":"user123","amount":10.12345,"currency":"USD"}""")
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.fieldErrors.amount").exists());
    }

    @Test
    void rejectsUnsupportedCurrency() throws Exception {
        postPayment("""
                {"accountId":"user123","amount":150.00,"currency":"XYZ"}""")
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.fieldErrors.currency").exists());
    }

    @Test
    void rejectsMalformedIpAddress() throws Exception {
        postPayment("""
                {"accountId":"user123","amount":150.00,"currency":"USD","ipAddress":"999.1.1.1"}""")
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.fieldErrors.ipAddress").exists());
    }

    @Test
    void acceptsOmittedIpAddress() throws Exception {
        when(producerService.publish(any(), any())).thenReturn("txn-2");
        postPayment("""
                {"accountId":"user123","amount":150.00,"currency":"USD"}""")
                .andExpect(status().isAccepted());
    }

    @Test
    void rejectsMalformedJson() throws Exception {
        postPayment("{not json")
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.code").value("MALFORMED_REQUEST"));
    }

    @Test
    void returnsServiceUnavailableWhenThePaymentWasNotRecorded() throws Exception {
        when(producerService.publish(any(), any()))
                .thenThrow(new PaymentPublishException("kafka down", new IllegalStateException()));
        postPayment(VALID)
                .andExpect(status().isServiceUnavailable())
                .andExpect(header().string("Retry-After", "5"))
                .andExpect(jsonPath("$.code").value("PAYMENT_NOT_RECORDED"));
    }

    @Test
    void surfacesEventTimeRejectionAsBadRequest() throws Exception {
        when(producerService.publish(any(), any()))
                .thenThrow(new InvalidPaymentException("timestamp", "is too far in the future"));
        postPayment(VALID)
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.fieldErrors.timestamp").exists());
    }
}
