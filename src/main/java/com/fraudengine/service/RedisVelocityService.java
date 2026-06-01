package com.fraudengine.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;

/*
 * HOW VELOCITY CHECK WORKS:
 *
 * For every user we keep a counter in Redis:
 *   Key:   "velocity:user123"
 *   Value: "4"  (number of transactions in the last 60 seconds)
 *   TTL:   60 seconds (auto-deletes after the window expires)
 *
 * Every new transaction → increment the counter.
 * If counter > 5 → velocity check fires.
 *
 * Why Redis and not MySQL?
 * MySQL query = ~20ms. Redis = ~0.3ms.
 * At 1000 tx/sec: MySQL would need 20,000ms/sec of query time = impossible.
 * Redis handles it with zero sweat.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class RedisVelocityService {

    private final RedisTemplate<String, String> redisTemplate;

    @Value("${app.fraud.velocity.window-seconds}")
    private long windowSeconds;

    @Value("${app.fraud.velocity.max-tx-per-minute}")
    private int maxTxPerWindow;

    private static final String VELOCITY_PREFIX    = "velocity:";
    private static final String BASELINE_PREFIX    = "baseline:";
    private static final String LOCATION_PREFIX    = "location:";

    // ── Velocity ─────────────────────────────────────────────────────────────

    /**
     * Increment the user's transaction counter and return the new count.
     * Counter auto-expires after the configured window.
     */
    public long incrementAndGetVelocity(String userId) {
        String key = VELOCITY_PREFIX + userId;
        Long count = redisTemplate.opsForValue().increment(key);
        if (count == null) count = 1L;

        // Set TTL only on the first increment (counter just created)
        if (count == 1) {
            redisTemplate.expire(key, Duration.ofSeconds(windowSeconds));
        }
        return count;
    }

    /**
     * Get current velocity without incrementing (for read-only checks).
     */
    public long getCurrentVelocity(String userId) {
        String val = redisTemplate.opsForValue().get(VELOCITY_PREFIX + userId);
        return val == null ? 0L : Long.parseLong(val);
    }

    /**
     * Returns true if the user has exceeded the velocity threshold.
     */
    public boolean isVelocityExceeded(String userId) {
        return getCurrentVelocity(userId) > maxTxPerWindow;
    }

    // ── Average amount baseline ───────────────────────────────────────────────

    /**
     * Store the user's average transaction amount as their baseline.
     * Updated after each transaction. Used for amount anomaly detection.
     */
    public void updateAmountBaseline(String userId, double newAverage) {
        String key = BASELINE_PREFIX + userId;
        redisTemplate.opsForValue().set(key, String.valueOf(newAverage),
                Duration.ofHours(24));
    }

    /**
     * Get user's baseline average amount. Returns -1 if not set yet (new user).
     */
    public double getAmountBaseline(String userId) {
        String val = redisTemplate.opsForValue().get(BASELINE_PREFIX + userId);
        return val == null ? -1 : Double.parseDouble(val);
    }

    // ── Location baseline ─────────────────────────────────────────────────────

    /**
     * Remember the user's usual transaction location.
     */
    public void updateLocationBaseline(String userId, String location) {
        redisTemplate.opsForValue().set(
                LOCATION_PREFIX + userId, location, Duration.ofDays(30));
    }

    /**
     * Get the user's usual location. Returns null if never seen before.
     */
    public String getLocationBaseline(String userId) {
        return redisTemplate.opsForValue().get(LOCATION_PREFIX + userId);
    }
}
