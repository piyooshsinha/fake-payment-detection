package com.fake.payment.processor.alerts;

import com.fake.payment.processor.model.FraudAlert;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;

/**
 * Suppresses repeat alerts about the same subject from the same rule.
 *
 * <p>Sliding windows are what make this necessary: a single burst of payments matches every
 * overlapping window it falls in, so a 60s window sliding every 10s produces up to six
 * identical velocity alerts for one incident. Paging an analyst six times for one event is
 * how alerting gets muted, so only the first finding in each suppression interval survives.
 *
 * <p>The interval comes from the alert itself ({@link FraudAlert#getSuppressionMillis()}), so
 * a per-transaction rule can opt out entirely. Keyed by {@link FraudAlert#suppressionKey()}
 * and driven by event time, so a replay produces the same output as the original run.
 */
public class AlertDeduplicator extends KeyedProcessFunction<String, FraudAlert, FraudAlert> {

    private static final long serialVersionUID = 1L;

    private final long stateTtlMillis;

    private transient ValueState<Long> lastEmittedEventTime;

    public AlertDeduplicator(Duration stateTtl) {
        this.stateTtlMillis = stateTtl.toMillis();
    }

    @Override
    public void open(Configuration parameters) {
        ValueStateDescriptor<Long> descriptor =
                new ValueStateDescriptor<>("last-emitted-event-time", Long.class);
        // Without a TTL this grows by one entry per subject ever seen and never shrinks.
        descriptor.enableTimeToLive(StateTtlConfig
                .newBuilder(Time.milliseconds(stateTtlMillis))
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .build());
        lastEmittedEventTime = getRuntimeContext().getState(descriptor);
    }

    @Override
    public void processElement(FraudAlert alert, Context ctx, Collector<FraudAlert> out) throws Exception {
        long suppression = alert.getSuppressionMillis();
        long eventTime = alert.getEventTimeMillis();

        if (suppression <= 0) {
            out.collect(alert);
            return;
        }

        Long lastEmitted = lastEmittedEventTime.value();
        if (lastEmitted != null && eventTime - lastEmitted < suppression) {
            return;
        }

        // Never move the marker backwards: alerts from overlapping windows can arrive slightly
        // out of order, and an older one must not reopen the suppression interval.
        lastEmittedEventTime.update(lastEmitted == null ? eventTime : Math.max(lastEmitted, eventTime));
        out.collect(alert);
    }
}
