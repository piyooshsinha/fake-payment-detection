package com.fake.payment.ingestion.security;

import com.fake.payment.ingestion.config.ApiKeyProperties;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.http.MediaType;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Rejects requests that do not carry a known API key, and attributes the ones that do.
 *
 * <p>Keys are compared as SHA-256 digests with {@link MessageDigest#isEqual}, which does not
 * short-circuit on the first differing byte. Comparing the raw strings with {@code equals}
 * leaks key material through response timing.
 *
 * <p>On success the caller's client id is put on the request and in the logging MDC, so the
 * rate limiter can bill the right client and every subsequent log line names who is calling.
 *
 * <p>This is deliberately minimal. A real deployment should terminate authentication at the
 * gateway with rotation and an audit trail; this exists so the endpoint is never reachable
 * unauthenticated by default, and so alerts can be traced to a source system.
 */
public class ApiKeyAuthFilter extends OncePerRequestFilter {

    private static final Logger log = LoggerFactory.getLogger(ApiKeyAuthFilter.class);

    private final String headerName;
    private final Map<String, byte[]> digestsByClientId;

    public ApiKeyAuthFilter(ApiKeyProperties properties) {
        this.headerName = properties.headerName();
        Map<String, byte[]> digests = new LinkedHashMap<>();
        properties.secretsByClientId().forEach((clientId, secret) -> digests.put(clientId, sha256(secret)));
        this.digestsByClientId = Map.copyOf(digests);
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {

        String presented = request.getHeader(headerName);
        String clientId = presented == null ? null : resolveClientId(presented);

        if (clientId == null) {
            log.warn("Rejected unauthenticated {} {} from {}",
                    request.getMethod(), request.getRequestURI(), request.getRemoteAddr());
            response.setStatus(HttpServletResponse.SC_UNAUTHORIZED);
            response.setContentType(MediaType.APPLICATION_JSON_VALUE);
            response.getWriter().write("{\"code\":\"UNAUTHORIZED\",\"message\":\"Missing or invalid API key\"}");
            return;
        }

        request.setAttribute(AuthenticatedClient.REQUEST_ATTRIBUTE, clientId);
        MDC.put(AuthenticatedClient.MDC_KEY, clientId);
        try {
            chain.doFilter(request, response);
        } finally {
            // Threads are pooled; a leaked MDC entry would mislabel the next request.
            MDC.remove(AuthenticatedClient.MDC_KEY);
        }
    }

    /** @return the matching client id, or null if the key is unknown. */
    private String resolveClientId(String presented) {
        byte[] presentedDigest = sha256(presented);
        String matched = null;
        for (Map.Entry<String, byte[]> candidate : digestsByClientId.entrySet()) {
            // No early exit: the number of comparisons must not depend on which key matched.
            if (MessageDigest.isEqual(candidate.getValue(), presentedDigest)) {
                matched = candidate.getKey();
            }
        }
        return matched;
    }

    private static byte[] sha256(String value) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }
}
