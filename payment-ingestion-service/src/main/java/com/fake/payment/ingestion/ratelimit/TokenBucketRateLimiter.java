package com.fake.payment.ingestion.ratelimit;

import java.time.Clock;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory token bucket, one bucket per caller.
 *
 * <p>Per-instance and therefore approximate across a fleet — the effective fleet limit is
 * this rate times the replica count. It is a backstop against a single runaway client, not a
 * fleet-wide quota; that belongs at the gateway.
 */
public class TokenBucketRateLimiter {

    private final long capacity;
    private final double refillTokensPerMilli;
    private final Clock clock;
    private final Map<String, Bucket> buckets = new ConcurrentHashMap<>();

    /** Buckets idle for longer than this are evicted so the map cannot grow without bound. */
    private final long idleEvictionMillis;

    public TokenBucketRateLimiter(int requestsPerMinute, int burst, Clock clock) {
        this.capacity = burst;
        this.refillTokensPerMilli = requestsPerMinute / 60_000.0;
        this.clock = clock;
        this.idleEvictionMillis = Math.max(60_000L, (long) (burst / refillTokensPerMilli));
    }

    /** @return true if the caller may proceed, consuming one token. */
    public boolean tryAcquire(String callerId) {
        long now = clock.millis();
        evictIdleBucketsOccasionally(now);
        Bucket bucket = buckets.computeIfAbsent(callerId, k -> new Bucket(capacity, now));
        return bucket.tryConsume(now, capacity, refillTokensPerMilli);
    }

    private void evictIdleBucketsOccasionally(long now) {
        // Cheap amortised sweep: only scan when the map has grown enough to matter.
        if (buckets.size() < 1_000) {
            return;
        }
        buckets.entrySet().removeIf(e -> now - e.getValue().lastRefillMillis() > idleEvictionMillis);
    }

    private static final class Bucket {
        private double tokens;
        private long lastRefillMillis;

        Bucket(long initialTokens, long now) {
            this.tokens = initialTokens;
            this.lastRefillMillis = now;
        }

        synchronized long lastRefillMillis() {
            return lastRefillMillis;
        }

        synchronized boolean tryConsume(long now, long capacity, double refillPerMilli) {
            long elapsed = Math.max(0L, now - lastRefillMillis);
            tokens = Math.min(capacity, tokens + elapsed * refillPerMilli);
            lastRefillMillis = now;
            if (tokens >= 1.0) {
                tokens -= 1.0;
                return true;
            }
            return false;
        }
    }
}
