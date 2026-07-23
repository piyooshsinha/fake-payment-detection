package com.fake.payment.processor.disposition;

import com.fake.payment.common.Disposition;
import com.fake.payment.processor.config.JobConfig;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;

import java.sql.Timestamp;
import java.sql.Types;

/**
 * Writes analyst verdicts into the {@code dispositions} table, one row per alert.
 *
 * <p>Upsert on {@code alert_key}, so an analyst who revises a verdict overwrites the old one
 * rather than creating a second, contradictory label — the newest verdict is the label. Because
 * a revision can only move a verdict forward in time, an out-of-order replay of an older verdict
 * must not clobber a newer one; the {@code WHERE} clause on the update enforces that.
 */
public final class DispositionJdbcSink {

    private static final String UPSERT = """
            INSERT INTO dispositions (
                alert_key, transaction_id, verdict, analyst, reason, decided_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT (alert_key) DO UPDATE SET
                transaction_id = EXCLUDED.transaction_id,
                verdict        = EXCLUDED.verdict,
                analyst        = EXCLUDED.analyst,
                reason         = EXCLUDED.reason,
                decided_at     = EXCLUDED.decided_at,
                updated_at     = NOW()
            WHERE EXCLUDED.decided_at >= dispositions.decided_at
            """;

    private DispositionJdbcSink() {
    }

    public static SinkFunction<Disposition> create(JobConfig config) {
        return JdbcSink.sink(
                UPSERT,
                (statement, d) -> {
                    statement.setString(1, d.getAlertKey());
                    if (d.getTransactionId() == null) {
                        statement.setNull(2, Types.VARCHAR);
                    } else {
                        statement.setString(2, d.getTransactionId());
                    }
                    statement.setString(3, d.getVerdict().name());
                    if (d.getAnalyst() == null) {
                        statement.setNull(4, Types.VARCHAR);
                    } else {
                        statement.setString(4, d.getAnalyst());
                    }
                    if (d.getReason() == null) {
                        statement.setNull(5, Types.VARCHAR);
                    } else {
                        statement.setString(5, d.getReason());
                    }
                    statement.setTimestamp(6, new Timestamp(d.getDecidedAtMillis()));
                },
                JdbcExecutionOptions.builder()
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
}
