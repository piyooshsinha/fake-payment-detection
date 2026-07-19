package com.fake.payment.ingestion.config;

import com.fake.payment.common.CurrencyConverter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.time.Clock;

@Configuration
public class DomainConfig {

    /** Injected rather than called statically so event-time bounds are testable. */
    @Bean
    public Clock clock() {
        return Clock.systemUTC();
    }

    /**
     * Static rate table. Swap for an FX-service-backed implementation before the conversion
     * accuracy matters; the ingestion service only uses it to reject unknown currencies.
     */
    @Bean
    public CurrencyConverter currencyConverter() {
        return CurrencyConverter.withDefaultRates();
    }
}
