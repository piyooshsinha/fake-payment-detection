package com.fake.payment.processor.model;

/** Stable rule identifiers. These are written to the database and read by downstream tooling. */
public final class Rules {

    public static final String AMOUNT_THRESHOLD = "AMOUNT_THRESHOLD";
    public static final String ACCOUNT_VELOCITY = "ACCOUNT_VELOCITY";
    public static final String IP_ACCOUNT_FANOUT = "IP_ACCOUNT_FANOUT";

    /**
     * The ML risk scorer. A rule id like the others on purpose: it emits the same FraudAlert
     * through the same deduplication and sinks, and stays exempt-able and explainable. The model
     * is a fourth signal beside the hand-written rules, not a replacement for them.
     */
    public static final String ML_RISK_SCORE = "ML_RISK_SCORE";

    public static final String SUBJECT_ACCOUNT = "ACCOUNT";
    public static final String SUBJECT_IP = "IP";

    public static final String UNIT_BASE_CURRENCY = "USD";
    public static final String UNIT_TRANSACTIONS = "TRANSACTIONS";
    public static final String UNIT_ACCOUNTS = "ACCOUNTS";
    public static final String UNIT_RISK_SCORE = "RISK_SCORE";

    private Rules() {
    }
}
