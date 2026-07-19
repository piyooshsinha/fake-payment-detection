package com.fake.payment.ingestion.security;

/** Where the authenticated caller's identity is carried between filters and the controller. */
public final class AuthenticatedClient {

    /** Request attribute holding the authenticated client id. */
    public static final String REQUEST_ATTRIBUTE = "app.clientId";

    /** MDC key, so every log line for the request names the caller. */
    public static final String MDC_KEY = "clientId";

    private AuthenticatedClient() {
    }
}
