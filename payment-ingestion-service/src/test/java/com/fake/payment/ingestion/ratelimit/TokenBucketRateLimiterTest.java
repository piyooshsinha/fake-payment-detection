package com.fake.payment.ingestion.ratelimit;

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TokenBucketRateLimiterTest {

    /** Hand-wound clock: rate limiting is a function of time, so the test must control it. */
    private static final class MutableClock extends Clock {
        private Instant now = Instant.parse("2026-07-19T12:00:00Z");

        void advanceMillis(long millis) {
            now = now.plusMillis(millis);
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return now;
        }
    }

    private final MutableClock clock = new MutableClock();

    @Test
    void allowsUpToTheBurstThenDenies() {
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(60, 5, clock);
        for (int i = 0; i < 5; i++) {
            assertTrue(limiter.tryAcquire("caller"), "request " + i + " should be allowed within burst");
        }
        assertFalse(limiter.tryAcquire("caller"));
    }

    @Test
    void refillsOverTime() {
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(60, 1, clock); // 1 per second
        assertTrue(limiter.tryAcquire("caller"));
        assertFalse(limiter.tryAcquire("caller"));

        clock.advanceMillis(1_000);
        assertTrue(limiter.tryAcquire("caller"));
    }

    @Test
    void doesNotRefillBeyondCapacity() {
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(60, 2, clock);
        clock.advanceMillis(600_000); // idle ten minutes
        assertTrue(limiter.tryAcquire("caller"));
        assertTrue(limiter.tryAcquire("caller"));
        assertFalse(limiter.tryAcquire("caller"), "capacity must cap accumulated tokens");
    }

    @Test
    void bucketsAreIndependentPerCaller() {
        TokenBucketRateLimiter limiter = new TokenBucketRateLimiter(60, 1, clock);
        assertTrue(limiter.tryAcquire("a"));
        assertFalse(limiter.tryAcquire("a"));
        assertTrue(limiter.tryAcquire("b"), "one caller exhausting its budget must not block another");
    }
}
