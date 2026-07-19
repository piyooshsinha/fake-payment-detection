package com.fake.payment.ingestion.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * @param requestsPerMinute sustained refill rate per caller.
 * @param burst             bucket capacity, i.e. how far a caller may run ahead of the rate.
 */
@ConfigurationProperties(prefix = "app.rate-limit")
public record RateLimitProperties(boolean enabled, int requestsPerMinute, int burst) {

    public RateLimitProperties {
        if (enabled && requestsPerMinute <= 0) {
            throw new IllegalStateException("app.rate-limit.requests-per-minute must be positive");
        }
        if (enabled && burst <= 0) {
            throw new IllegalStateException("app.rate-limit.burst must be positive");
        }
    }
}
