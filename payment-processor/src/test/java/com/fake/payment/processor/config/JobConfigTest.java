package com.fake.payment.processor.config;

import com.fake.payment.processor.model.Rules;
import org.apache.flink.api.java.utils.ParameterTool;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JobConfigTest {

    private static JobConfig config(Map<String, String> overrides) {
        Map<String, String> params = new HashMap<>();
        params.put("jdbc.password", "test-password");
        params.putAll(overrides);
        return JobConfig.from(ParameterTool.fromMap(params));
    }

    @Test
    void requiresADatabasePassword() {
        // No default, ever: a job that will not start beats one that ships a credential.
        IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> JobConfig.from(ParameterTool.fromMap(Map.of())));
        assertTrue(e.getMessage().contains("DB_PASSWORD"), e.getMessage());
    }

    @Test
    void neverPutsThePasswordInItsStringForm() {
        // toString reaches the logs and the Flink UI.
        assertFalse(config(Map.of()).toString().contains("test-password"));
    }

    @Test
    void parsesPerRuleAccountExemptions() {
        JobConfig config = config(Map.of("rules.exempt.velocity.accounts", "settlement-1, settlement-2"));
        assertTrue(config.exemptions()
                .isExempt(Rules.ACCOUNT_VELOCITY, Rules.SUBJECT_ACCOUNT, "settlement-1"));
        assertTrue(config.exemptions()
                .isExempt(Rules.ACCOUNT_VELOCITY, Rules.SUBJECT_ACCOUNT, "settlement-2"));
        assertFalse(config.exemptions()
                .isExempt(Rules.AMOUNT_THRESHOLD, Rules.SUBJECT_ACCOUNT, "settlement-1"));
    }

    @Test
    void parsesGlobalExemptions() {
        JobConfig config = config(Map.of("rules.exempt.accounts", "internal-treasury"));
        assertTrue(config.exemptions()
                .isExempt(Rules.AMOUNT_THRESHOLD, Rules.SUBJECT_ACCOUNT, "internal-treasury"));
        assertTrue(config.exemptions()
                .isExempt(Rules.ACCOUNT_VELOCITY, Rules.SUBJECT_ACCOUNT, "internal-treasury"));
    }

    @Test
    void parsesIpExemptions() {
        JobConfig config = config(Map.of("rules.exempt.ip-fanout.ips", "10.0.0.1"));
        assertTrue(config.exemptions().isExempt(Rules.IP_ACCOUNT_FANOUT, Rules.SUBJECT_IP, "10.0.0.1"));
    }

    @Test
    void exemptsNothingByDefault() {
        assertTrue(config(Map.of()).exemptions().isEmpty());
    }

    @Test
    void publishesAlertsToKafkaByDefault() {
        assertTrue(config(Map.of()).publishAlertsToKafka());
        assertEquals("fraud-alerts", config(Map.of()).alertsTopic());
    }

    @Test
    void alertPublishingCanBeTurnedOff() {
        assertFalse(config(Map.of("alerts.publish-to-kafka", "false")).publishAlertsToKafka());
    }

    @Test
    void rejectsASlideLongerThanItsWindow() {
        assertThrows(IllegalArgumentException.class, () -> config(Map.of(
                "rule.velocity.window-seconds", "60",
                "rule.velocity.slide-seconds", "120")));
    }

    @Test
    void rejectsANonPositiveAmountThreshold() {
        assertThrows(IllegalArgumentException.class, () -> config(Map.of("rule.amount.threshold", "0")));
    }

    @Test
    void rejectsAThresholdBelowOne() {
        assertThrows(IllegalArgumentException.class,
                () -> config(Map.of("rule.velocity.max-transactions", "0")));
    }

    @Test
    void rejectsAParallelismBelowOne() {
        assertThrows(IllegalArgumentException.class, () -> config(Map.of("parallelism", "0")));
    }
}
