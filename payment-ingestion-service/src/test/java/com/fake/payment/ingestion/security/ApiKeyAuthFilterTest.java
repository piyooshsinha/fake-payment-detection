package com.fake.payment.ingestion.security;

import com.fake.payment.ingestion.config.ApiKeyProperties;
import jakarta.servlet.FilterChain;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

class ApiKeyAuthFilterTest {

    private final ApiKeyProperties properties =
            new ApiKeyProperties(true, List.of("acme:good-key", "globex:other-key"), "X-API-Key");
    private final ApiKeyAuthFilter filter = new ApiKeyAuthFilter(properties);
    private final FilterChain chain = mock(FilterChain.class);

    private MockHttpServletRequest lastRequest;

    private MockHttpServletResponse invokeWith(String headerValue) throws Exception {
        lastRequest = new MockHttpServletRequest("POST", "/api/v1/payments");
        if (headerValue != null) {
            lastRequest.addHeader("X-API-Key", headerValue);
        }
        MockHttpServletResponse response = new MockHttpServletResponse();
        filter.doFilter(lastRequest, response, chain);
        return response;
    }

    @Test
    void passesThroughWithAKnownKey() throws Exception {
        assertEquals(200, invokeWith("good-key").getStatus());
        verify(chain).doFilter(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());
    }

    @Test
    void acceptsAnyConfiguredKey() throws Exception {
        assertEquals(200, invokeWith("other-key").getStatus());
    }

    @Test
    void rejectsAnUnknownKey() throws Exception {
        assertEquals(401, invokeWith("wrong-key").getStatus());
        verify(chain, never()).doFilter(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.any());
    }

    @Test
    void rejectsAMissingHeader() throws Exception {
        assertEquals(401, invokeWith(null).getStatus());
    }

    @Test
    void rejectsAKeyThatIsAPrefixOfAValidOne() throws Exception {
        assertEquals(401, invokeWith("good").getStatus());
    }

    @Test
    void attributesTheRequestToTheOwningClient() throws Exception {
        invokeWith("good-key");
        assertEquals("acme", lastRequest.getAttribute(AuthenticatedClient.REQUEST_ATTRIBUTE));
    }

    @Test
    void attributesEachClientSeparately() throws Exception {
        invokeWith("other-key");
        assertEquals("globex", lastRequest.getAttribute(AuthenticatedClient.REQUEST_ATTRIBUTE));
    }

    @Test
    void leavesNoAttributionBehindOnRejection() throws Exception {
        invokeWith("wrong-key");
        assertNull(lastRequest.getAttribute(AuthenticatedClient.REQUEST_ATTRIBUTE));
    }

    @Test
    void enabledAuthWithNoKeysFailsFastRatherThanAllowingEveryone() {
        IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> new ApiKeyProperties(true, List.of(), "X-API-Key"));
        assertEquals(true, e.getMessage().contains("API_KEYS"));
    }

    @Test
    void blankKeysAreDiscardedSoTrailingCommasCannotCreateAnEmptyCredential() {
        assertThrows(IllegalStateException.class,
                () -> new ApiKeyProperties(true, List.of("  ", ""), "X-API-Key"));
    }

    @Test
    void rejectsAKeyWithNoClientId() {
        // A bare secret cannot be attributed to anyone.
        assertThrows(IllegalStateException.class,
                () -> new ApiKeyProperties(true, List.of("just-a-secret"), "X-API-Key"));
        assertThrows(IllegalStateException.class,
                () -> new ApiKeyProperties(true, List.of(":secret-with-no-client"), "X-API-Key"));
        assertThrows(IllegalStateException.class,
                () -> new ApiKeyProperties(true, List.of("client-with-no-secret:"), "X-API-Key"));
    }

    @Test
    void rejectsDuplicateClientIdsBecauseAttributionWouldBeAmbiguous() {
        ApiKeyProperties duplicated =
                new ApiKeyProperties(true, List.of("acme:key-1", "acme:key-2"), "X-API-Key");
        assertThrows(IllegalStateException.class, duplicated::secretsByClientId);
    }
}
