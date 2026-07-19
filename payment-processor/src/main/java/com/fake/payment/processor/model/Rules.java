package com.fake.payment.processor.model;

/** Stable rule identifiers. These are written to the database and read by downstream tooling. */
public final class Rules {

    public static final String AMOUNT_THRESHOLD = "AMOUNT_THRESHOLD";
    public static final String ACCOUNT_VELOCITY = "ACCOUNT_VELOCITY";
    public static final String IP_ACCOUNT_FANOUT = "IP_ACCOUNT_FANOUT";

    public static final String SUBJECT_ACCOUNT = "ACCOUNT";
    public static final String SUBJECT_IP = "IP";

    public static final String UNIT_BASE_CURRENCY = "USD";
    public static final String UNIT_TRANSACTIONS = "TRANSACTIONS";
    public static final String UNIT_ACCOUNTS = "ACCOUNTS";

    private Rules() {
    }
}
