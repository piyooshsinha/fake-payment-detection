package com.fake.payment.processor.alerts;

import com.fake.payment.processor.config.JobConfig;
import com.fake.payment.processor.model.FraudAlert;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;

import java.sql.Timestamp;
import java.sql.Types;

/**
 * Writes alerts to Postgres idempotently.
 *
 * <p>The JDBC sink is at-least-once: after a restart Flink replays from the last checkpoint
 * and re-emits alerts that were already written. {@code ON CONFLICT (alert_key) DO NOTHING}
 * against the unique index makes the replay a no-op, so recovery does not manufacture
 * duplicate findings.
 */
public final class FraudAlertJdbcSink {

    private static final String UPSERT = """
            INSERT INTO fraud_alerts (
                alert_key, rule_id, subject_type, subject_id, account_id, transaction_id,
                reason, trigger_value, trigger_unit, details, event_time, detected_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, CAST(? AS jsonb), ?, ?)
            ON CONFLICT (alert_key) DO NOTHING
            """;

    private FraudAlertJdbcSink() {
    }

    public static SinkFunction<FraudAlert> create(JobConfig config) {
        return JdbcSink.sink(
                UPSERT,
                (statement, alert) -> {
                    statement.setString(1, alert.getAlertKey());
                    statement.setString(2, alert.getRuleId());
                    statement.setString(3, alert.getSubjectType());
                    statement.setString(4, alert.getSubjectId());
                    setNullableString(statement, 5, alert.getAccountId());
                    setNullableString(statement, 6, alert.getTransactionId());
                    statement.setString(7, alert.getReason());
                    statement.setDouble(8, alert.getTriggerValue());
                    statement.setString(9, alert.getTriggerUnit());
                    statement.setString(10, alert.getDetailsJson() == null ? "{}" : alert.getDetailsJson());
                    statement.setTimestamp(11, new Timestamp(alert.getEventTimeMillis()));
                    statement.setTimestamp(12, new Timestamp(alert.getDetectedAtMillis()));
                },
                JdbcExecutionOptions.builder()
                        // Alerts are low volume and time sensitive: a small batch flushed every
                        // few hundred milliseconds beats a 1000-row batch nobody sees for an hour.
                        .withBatchSize(config.jdbcBatchSize())
                        .withBatchIntervalMs(config.jdbcBatchIntervalMs())
                        .withMaxRetries(config.jdbcMaxRetries())
                        .build(),
                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                        .withUrl(config.jdbcUrl())
                        .withDriverName("org.postgresql.Driver")
                        .withUsername(config.jdbcUsername())
                        .withPassword(config.jdbcPassword())
                        .build());
    }

    private static void setNullableString(java.sql.PreparedStatement statement, int index, String value)
            throws java.sql.SQLException {
        if (value == null) {
            statement.setNull(index, Types.VARCHAR);
        } else {
            statement.setString(index, value);
        }
    }
}
