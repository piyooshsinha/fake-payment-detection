package com.fake.payment.processor.ml;

import com.fake.payment.common.CurrencyConverter;
import com.fake.payment.common.Payment;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;

/**
 * Builds each account's behavioural baseline online and attaches a feature vector to every
 * payment. Keyed by account, so one account's history never bleeds into another's.
 *
 * <p>This is where the "learning" happens: no batch job, no labels — just each account's own
 * stream folded into exponentially weighted statistics. Crucially the features are computed
 * from the state <em>before</em> the current payment is folded in, so a payment is always scored
 * against the account as it was known just before it arrived, never against a baseline that
 * already includes the payment being judged.
 *
 * <p>State is bounded on every axis: the statistics are fixed-size, the known-IP and
 * known-currency sets are capped, and a TTL frees everything for accounts that go dormant. An
 * unbounded per-account set would make this the largest and most dangerous state in the job.
 */
public class FeatureExtractionFunction extends KeyedProcessFunction<String, Payment, ScoredPayment> {

    private static final long serialVersionUID = 1L;

    private final CurrencyConverter converter;
    private final double alpha;
    private final long minWarmupPayments;
    private final int ipCap;
    private final int currencyCap;
    private final long stateTtlMillis;

    private transient ValueState<OnlineStats> amountStats;
    private transient ValueState<OnlineStats> interArrivalStats;
    private transient ValueState<Long> lastEventTimeMillis;
    private transient ValueState<Long> paymentCount;
    private transient MapState<String, Boolean> knownIps;
    private transient ValueState<Integer> knownIpCount;
    private transient MapState<String, Boolean> knownCurrencies;

    public FeatureExtractionFunction(CurrencyConverter converter, double alpha, long minWarmupPayments,
                                     int ipCap, int currencyCap, Duration stateTtl) {
        this.converter = converter;
        this.alpha = alpha;
        this.minWarmupPayments = minWarmupPayments;
        this.ipCap = ipCap;
        this.currencyCap = currencyCap;
        this.stateTtlMillis = stateTtl.toMillis();
    }

    @Override
    public void open(Configuration parameters) {
        StateTtlConfig ttl = StateTtlConfig
                .newBuilder(Time.milliseconds(stateTtlMillis))
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .build();

        ValueStateDescriptor<OnlineStats> amount =
                new ValueStateDescriptor<>("amount-stats", OnlineStats.class);
        ValueStateDescriptor<OnlineStats> interArrival =
                new ValueStateDescriptor<>("inter-arrival-stats", OnlineStats.class);
        ValueStateDescriptor<Long> lastSeen =
                new ValueStateDescriptor<>("last-event-time", Long.class);
        ValueStateDescriptor<Long> count =
                new ValueStateDescriptor<>("payment-count", Long.class);
        MapStateDescriptor<String, Boolean> ips =
                new MapStateDescriptor<>("known-ips", TypeInformation.of(String.class),
                        TypeInformation.of(Boolean.class));
        ValueStateDescriptor<Integer> ipCount =
                new ValueStateDescriptor<>("known-ip-count", Integer.class);
        MapStateDescriptor<String, Boolean> currencies =
                new MapStateDescriptor<>("known-currencies", TypeInformation.of(String.class),
                        TypeInformation.of(Boolean.class));

        for (ValueStateDescriptor<?> d : new ValueStateDescriptor<?>[]{amount, interArrival, lastSeen, count, ipCount}) {
            d.enableTimeToLive(ttl);
        }
        ips.enableTimeToLive(ttl);
        currencies.enableTimeToLive(ttl);

        amountStats = getRuntimeContext().getState(amount);
        interArrivalStats = getRuntimeContext().getState(interArrival);
        lastEventTimeMillis = getRuntimeContext().getState(lastSeen);
        paymentCount = getRuntimeContext().getState(count);
        knownIps = getRuntimeContext().getMapState(ips);
        knownIpCount = getRuntimeContext().getState(ipCount);
        knownCurrencies = getRuntimeContext().getMapState(currencies);
    }

    @Override
    public void processElement(Payment payment, Context ctx, Collector<ScoredPayment> out) throws Exception {
        double amountBase = converter.toBaseCurrency(payment.getAmount(), payment.getCurrency()).doubleValue();

        OnlineStats amount = orInit(amountStats, amountStats.value());
        OnlineStats interArrival = orInit(interArrivalStats, interArrivalStats.value());
        long count = orZero(paymentCount.value());
        Long lastSeen = lastEventTimeMillis.value();

        RiskFeatures features = extract(payment, amountBase, amount, interArrival, count, lastSeen);
        out.collect(new ScoredPayment(payment, features));

        // Fold the current payment into the baseline only after scoring it against history.
        amount.update(amountBase);
        amountStats.update(amount);

        if (lastSeen != null) {
            double gapSeconds = (payment.getTimestamp() - lastSeen) / 1000.0;
            if (gapSeconds > 0) {
                // Skip non-positive gaps from out-of-order arrivals rather than poison the
                // baseline with a zero or negative inter-arrival time.
                interArrival.update(gapSeconds);
                interArrivalStats.update(interArrival);
            }
        }
        lastEventTimeMillis.update(Math.max(orMin(lastSeen), payment.getTimestamp()));
        paymentCount.update(count + 1);

        recordSeen(payment.getIpAddress(), knownIps, knownIpCount, ipCap, true);
        recordSeenUncounted(payment.getCurrency(), knownCurrencies, currencyCap);
    }

    private RiskFeatures extract(Payment payment, double amountBase, OnlineStats amount,
                                 OnlineStats interArrival, long count, Long lastSeen) throws Exception {
        double amountZScore = amount.count() > 0 ? amount.zScore(amountBase) : 0.0;

        double logAmountRatio = 0.0;
        if (amount.count() > 0 && amount.mean() > 1e-9 && amountBase > 1e-9) {
            logAmountRatio = Math.log(amountBase / amount.mean());
        }

        double velocityRatio = 1.0;
        if (interArrival.count() > 0 && lastSeen != null) {
            double gapSeconds = (payment.getTimestamp() - lastSeen) / 1000.0;
            if (gapSeconds > 1e-6) {
                // Baseline gap divided by this gap: >1 means faster than the account's norm.
                velocityRatio = interArrival.mean() / gapSeconds;
            }
        }

        double newIp = 0.0;
        if (payment.getIpAddress() != null && !payment.getIpAddress().isBlank()
                && !knownIps.contains(payment.getIpAddress())) {
            newIp = 1.0;
        }
        double newCurrency = knownCurrencies.contains(payment.getCurrency()) ? 0.0 : 1.0;

        boolean warm = count >= minWarmupPayments;
        return new RiskFeatures(amountZScore, logAmountRatio, velocityRatio, newIp, newCurrency,
                count, warm, amountBase);
    }

    /** Adds a value to a capped set; once at capacity it stops learning rather than evict. */
    private void recordSeen(String value, MapState<String, Boolean> set, ValueState<Integer> counter,
                            int cap, boolean counted) throws Exception {
        if (value == null || value.isBlank() || set.contains(value)) {
            return;
        }
        Integer current = counter.value();
        int size = current == null ? 0 : current;
        if (size < cap) {
            set.put(value, Boolean.TRUE);
            if (counted) {
                counter.update(size + 1);
            }
        }
    }

    private void recordSeenUncounted(String value, MapState<String, Boolean> set, int cap) throws Exception {
        // Currency cardinality is tiny; count entries directly rather than keep a counter.
        if (value == null || value.isBlank() || set.contains(value)) {
            return;
        }
        int size = 0;
        for (String ignored : set.keys()) {
            size++;
            if (size >= cap) {
                return;
            }
        }
        set.put(value, Boolean.TRUE);
    }

    private OnlineStats orInit(ValueState<OnlineStats> state, OnlineStats current) {
        return current != null ? current : new OnlineStats(alpha);
    }

    private static long orZero(Long value) {
        return value == null ? 0L : value;
    }

    private static long orMin(Long value) {
        return value == null ? Long.MIN_VALUE : value;
    }
}
