package com.fake.payment.ingestion.ratelimit;

import com.fake.payment.ingestion.config.ApiKeyProperties;
import com.fake.payment.ingestion.security.AuthenticatedClient;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

public class RateLimitFilter extends OncePerRequestFilter {

    private final TokenBucketRateLimiter limiter;
    private final String apiKeyHeader;

    public RateLimitFilter(TokenBucketRateLimiter limiter, ApiKeyProperties apiKeyProperties) {
        this.limiter = limiter;
        this.apiKeyHeader = apiKeyProperties.headerName();
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {

        if (!limiter.tryAcquire(callerId(request))) {
            response.setStatus(429);
            response.setHeader(HttpHeaders.RETRY_AFTER, "1");
            response.setContentType(MediaType.APPLICATION_JSON_VALUE);
            response.getWriter().write("{\"code\":\"RATE_LIMITED\",\"message\":\"Too many requests\"}");
            return;
        }
        chain.doFilter(request, response);
    }

    /**
     * Bill the authenticated client where there is one, so a client cannot evade its limit by
     * rotating source addresses and one noisy integration cannot exhaust another's budget.
     * Falls back to a hash of the presented key (unauthenticated paths), then the peer address.
     * The raw key is never used as a map key.
     */
    private String callerId(HttpServletRequest request) {
        Object clientId = request.getAttribute(AuthenticatedClient.REQUEST_ATTRIBUTE);
        if (clientId instanceof String id && !id.isBlank()) {
            return "client:" + id;
        }
        String apiKey = request.getHeader(apiKeyHeader);
        if (apiKey != null && !apiKey.isBlank()) {
            return "key:" + sha256Hex(apiKey);
        }
        return "ip:" + request.getRemoteAddr();
    }

    private static String sha256Hex(String value) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 unavailable", e);
        }
    }
}
