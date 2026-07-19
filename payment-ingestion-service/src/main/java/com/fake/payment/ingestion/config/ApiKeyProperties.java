package com.fake.payment.ingestion.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * API key authentication settings.
 *
 * <p>Keys are configured as {@code clientId:secret} pairs rather than bare secrets so that
 * every request can be attributed to a caller. Without an identifier, a leaked key can only be
 * dealt with by rotating all of them, a misbehaving integration cannot be rate limited
 * separately from the well-behaved ones, and a fraudulent payment cannot be traced back to the
 * system that submitted it.
 *
 * <p>Fails startup when authentication is enabled but no keys are configured. The alternative
 * — quietly allowing every request — turns a missing environment variable into an open
 * payment endpoint, and nothing in the logs would say so.
 */
@ConfigurationProperties(prefix = "app.security.api-key-auth")
public record ApiKeyProperties(boolean enabled, List<String> keys, String headerName) {

    public ApiKeyProperties {
        keys = keys == null ? List.of()
                : keys.stream().map(String::trim).filter(k -> !k.isEmpty()).toList();
        headerName = Objects.requireNonNullElse(headerName, "X-API-Key");

        if (enabled && keys.isEmpty()) {
            throw new IllegalStateException(
                    "app.security.api-key-auth is enabled but app.security.api-key-auth.keys is empty. "
                            + "Set the API_KEYS environment variable, or set API_KEY_AUTH_ENABLED=false "
                            + "if this instance sits behind a gateway that already authenticates callers.");
        }

        for (String entry : keys) {
            int separator = entry.indexOf(':');
            if (separator <= 0 || separator == entry.length() - 1) {
                throw new IllegalStateException(
                        "Malformed API key entry. Expected 'clientId:secret', got '"
                                + entry.substring(0, Math.min(entry.length(), separator + 1)) + "...'");
            }
        }
    }

    /**
     * @return client id to secret, in configuration order. Duplicate client ids are rejected:
     *         silently keeping one of two would make attribution a lie.
     */
    public Map<String, String> secretsByClientId() {
        Map<String, String> credentials = new LinkedHashMap<>();
        for (String entry : keys) {
            int separator = entry.indexOf(':');
            String clientId = entry.substring(0, separator).trim();
            String secret = entry.substring(separator + 1).trim();
            if (credentials.putIfAbsent(clientId, secret) != null) {
                throw new IllegalStateException("Duplicate API key client id: " + clientId);
            }
        }
        return credentials;
    }
}
