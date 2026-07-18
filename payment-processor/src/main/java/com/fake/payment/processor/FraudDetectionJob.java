package com.fake.payment.processor;

import com.fake.payment.processor.model.FraudAlert;
import com.fake.payment.processor.model.Payment;
import com.fake.payment.processor.rules.AmountRuleFilterFunction;
import com.fake.payment.processor.rules.VelocityRuleProcessWindowFunction;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;

import java.sql.Timestamp;

public class FraudDetectionJob {

    private static final ObjectMapper mapper = new ObjectMapper();

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers("localhost:9092")
                .setTopics("payments")
                .setGroupId("fraud-detector-group")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<String> kafkaStream = env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka Source");

        DataStream<Payment> payments = kafkaStream.map(new MapFunction<String, Payment>() {
            @Override
            public Payment map(String value) throws Exception {
                return mapper.readValue(value, Payment.class);
            }
        });

        // Rule 1: High Amount (Stateless)
        DataStream<FraudAlert> highAmountAlerts = payments
                .filter(new AmountRuleFilterFunction(10000.0))
                .map(new MapFunction<Payment, FraudAlert>() {
                    @Override
                    public FraudAlert map(Payment payment) {
                        return new FraudAlert(
                                payment.getAccountId(),
                                "High Amount Threshold Exceeded",
                                payment.getAmount(),
                                new Timestamp(System.currentTimeMillis())
                        );
                    }
                });

        // Rule 2: High Velocity (Stateful Windowing)
        // > 5 transactions in 1 minute per account
        DataStream<FraudAlert> highVelocityAlerts = payments
                .keyBy(Payment::getAccountId)
                .window(TumblingProcessingTimeWindows.of(Time.minutes(1)))
                .process(new VelocityRuleProcessWindowFunction(5));

        // Union alerts
        DataStream<FraudAlert> allAlerts = highAmountAlerts.union(highVelocityAlerts);

        // Sink to PostgreSQL
        allAlerts.addSink(JdbcSink.sink(
                "INSERT INTO fraud_alerts (account_id, alert_reason, trigger_value, created_at) VALUES (?, ?, ?, ?)",
                (statement, alert) -> {
                    statement.setString(1, alert.getAccountId());
                    statement.setString(2, alert.getAlertReason());
                    statement.setDouble(3, alert.getTriggerValue());
                    statement.setTimestamp(4, alert.getCreatedAt());
                },
                JdbcExecutionOptions.builder()
                        .withBatchSize(1000)
                        .withBatchIntervalMs(200)
                        .withMaxRetries(5)
                        .build(),
                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                        .withUrl("jdbc:postgresql://localhost:5432/fraud_db")
                        .withDriverName("org.postgresql.Driver")
                        .withUsername("fraud_user")
                        .withPassword("fraud_password")
                        .build()
        ));

        env.execute("Fake Payment Detection Job");
    }
}
