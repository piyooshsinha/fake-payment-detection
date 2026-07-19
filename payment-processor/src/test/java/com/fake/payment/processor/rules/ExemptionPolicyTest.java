package com.fake.payment.processor.rules;

import com.fake.payment.processor.model.Rules;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ExemptionPolicyTest {

    @Test
    void exemptsNothingByDefault() {
        assertFalse(ExemptionPolicy.none().isExempt(Rules.ACCOUNT_VELOCITY, Rules.SUBJECT_ACCOUNT, "user1"));
        assertTrue(ExemptionPolicy.none().isEmpty());
    }

    @Test
    void exemptsASubjectForOneRule() {
        ExemptionPolicy policy = ExemptionPolicy.builder()
                .exempt(Rules.ACCOUNT_VELOCITY, Rules.SUBJECT_ACCOUNT, "settlement-1")
                .build();
        assertTrue(policy.isExempt(Rules.ACCOUNT_VELOCITY, Rules.SUBJECT_ACCOUNT, "settlement-1"));
    }

    @Test
    void doesNotLeakAcrossRules() {
        ExemptionPolicy policy = ExemptionPolicy.builder()
                .exempt(Rules.ACCOUNT_VELOCITY, Rules.SUBJECT_ACCOUNT, "settlement-1")
                .build();
        // Exempting a settlement account from velocity must not stop the amount rule watching it.
        assertFalse(policy.isExempt(Rules.AMOUNT_THRESHOLD, Rules.SUBJECT_ACCOUNT, "settlement-1"));
    }

    @Test
    void doesNotLeakAcrossSubjectTypes() {
        ExemptionPolicy policy = ExemptionPolicy.builder()
                .exempt(Rules.IP_ACCOUNT_FANOUT, Rules.SUBJECT_IP, "10.0.0.7")
                .build();
        assertFalse(policy.isExempt(Rules.IP_ACCOUNT_FANOUT, Rules.SUBJECT_ACCOUNT, "10.0.0.7"));
    }

    @Test
    void doesNotLeakAcrossSubjects() {
        ExemptionPolicy policy = ExemptionPolicy.builder()
                .exempt(Rules.ACCOUNT_VELOCITY, Rules.SUBJECT_ACCOUNT, "settlement-1")
                .build();
        assertFalse(policy.isExempt(Rules.ACCOUNT_VELOCITY, Rules.SUBJECT_ACCOUNT, "settlement-2"));
    }

    @Test
    void wildcardExemptsEveryRule() {
        ExemptionPolicy policy = ExemptionPolicy.builder()
                .exempt(ExemptionPolicy.ALL_RULES, Rules.SUBJECT_ACCOUNT, "internal-treasury")
                .build();
        assertTrue(policy.isExempt(Rules.ACCOUNT_VELOCITY, Rules.SUBJECT_ACCOUNT, "internal-treasury"));
        assertTrue(policy.isExempt(Rules.AMOUNT_THRESHOLD, Rules.SUBJECT_ACCOUNT, "internal-treasury"));
    }

    @Test
    void parsesACommaSeparatedList() {
        ExemptionPolicy policy = ExemptionPolicy.builder()
                .exempt(Rules.ACCOUNT_VELOCITY, Rules.SUBJECT_ACCOUNT, " a , b ,c ")
                .build();
        assertTrue(policy.isExempt(Rules.ACCOUNT_VELOCITY, Rules.SUBJECT_ACCOUNT, "a"));
        assertTrue(policy.isExempt(Rules.ACCOUNT_VELOCITY, Rules.SUBJECT_ACCOUNT, "b"));
        assertTrue(policy.isExempt(Rules.ACCOUNT_VELOCITY, Rules.SUBJECT_ACCOUNT, "c"));
    }

    @Test
    void ignoresBlankEntriesSoATrailingCommaExemptsNothing() {
        ExemptionPolicy policy = ExemptionPolicy.builder()
                .exempt(Rules.ACCOUNT_VELOCITY, Rules.SUBJECT_ACCOUNT, "a,,")
                .exempt(Rules.AMOUNT_THRESHOLD, Rules.SUBJECT_ACCOUNT, "  ")
                .build();
        assertFalse(policy.isExempt(Rules.ACCOUNT_VELOCITY, Rules.SUBJECT_ACCOUNT, ""));
        assertFalse(policy.isExempt(Rules.AMOUNT_THRESHOLD, Rules.SUBJECT_ACCOUNT, ""));
        assertTrue(policy.isExempt(Rules.ACCOUNT_VELOCITY, Rules.SUBJECT_ACCOUNT, "a"));
    }

    @Test
    void handlesANullSubject() {
        ExemptionPolicy policy = ExemptionPolicy.builder()
                .exempt(ExemptionPolicy.ALL_RULES, Rules.SUBJECT_ACCOUNT, "a")
                .build();
        // IP fan-out alerts carry a null accountId.
        assertFalse(policy.isExempt(Rules.AMOUNT_THRESHOLD, Rules.SUBJECT_ACCOUNT, null));
    }
}
