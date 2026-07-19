package com.fake.payment.ingestion.config;

import com.fake.payment.ingestion.ratelimit.RateLimitFilter;
import com.fake.payment.ingestion.ratelimit.TokenBucketRateLimiter;
import com.fake.payment.ingestion.security.ApiKeyAuthFilter;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;

import java.time.Clock;

/**
 * Filters are registered explicitly rather than as {@code @Component}s so their order and
 * URL patterns are stated in one place: authentication must run before rate limiting (an
 * unauthenticated flood should not consume an authenticated caller's budget), and neither
 * should sit in front of the actuator health probes that Kubernetes calls.
 */
@Configuration
public class WebFilterConfig {

    private static final String API_PATTERN = "/api/*";

    @Bean
    public FilterRegistrationBean<ApiKeyAuthFilter> apiKeyAuthFilter(ApiKeyProperties properties) {
        FilterRegistrationBean<ApiKeyAuthFilter> registration =
                new FilterRegistrationBean<>(new ApiKeyAuthFilter(properties));
        registration.addUrlPatterns(API_PATTERN);
        registration.setOrder(Ordered.HIGHEST_PRECEDENCE + 10);
        registration.setEnabled(properties.enabled());
        return registration;
    }

    @Bean
    public FilterRegistrationBean<RateLimitFilter> rateLimitFilter(RateLimitProperties rateLimitProperties,
                                                                   ApiKeyProperties apiKeyProperties,
                                                                   Clock clock) {
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(
                Math.max(1, rateLimitProperties.requestsPerMinute()),
                Math.max(1, rateLimitProperties.burst()),
                clock);
        FilterRegistrationBean<RateLimitFilter> registration =
                new FilterRegistrationBean<>(new RateLimitFilter(limiter, apiKeyProperties));
        registration.addUrlPatterns(API_PATTERN);
        registration.setOrder(Ordered.HIGHEST_PRECEDENCE + 20);
        registration.setEnabled(rateLimitProperties.enabled());
        return registration;
    }
}
