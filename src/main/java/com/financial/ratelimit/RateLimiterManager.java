package com.financial.ratelimit;

import akka.actor.typed.ActorSystem;
import akka.actor.typed.javadsl.Behaviors;
import com.google.common.util.concurrent.RateLimiter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * A rate limiter that can be used to limit the rate of operations per client.
 * Uses Guava's RateLimiter under the hood.
 */
public class RateLimiterManager {
    private static final Logger logger = LoggerFactory.getLogger(RateLimiterManager.class);
    
    private final Map<String, RateLimiter> rateLimiters = new ConcurrentHashMap<>();
    private final double defaultPermitsPerSecond;
    private final Duration warmupPeriod;
    private final ActorSystem<?> system;
    
    /**
     * Create a new RateLimiterManager with the specified default rate.
     * 
     * @param system The actor system
     * @param defaultPermitsPerSecond The default number of permits per second to allow
     * @param warmupPeriod The warmup period for the rate limiter
     */
    public RateLimiterManager(ActorSystem<?> system, double defaultPermitsPerSecond, Duration warmupPeriod) {
        this.system = system;
        this.defaultPermitsPerSecond = defaultPermitsPerSecond;
        this.warmupPeriod = warmupPeriod;
    }
    
    /**
     * Try to acquire a permit for the specified client.
     * 
     * @param clientId The client ID to check
     * @return true if the request is allowed, false if rate limited
     */
    public boolean tryAcquire(String clientId) {
        return getOrCreateRateLimiter(clientId).tryAcquire();
    }
    
    /**
     * Try to acquire a permit for the specified client, waiting up to the timeout if necessary.
     * 
     * @param clientId The client ID to check
     * @param timeout The maximum time to wait for a permit
     * @param unit The time unit of the timeout
     * @return true if the request is allowed, false if rate limited
     */
    public boolean tryAcquire(String clientId, long timeout, TimeUnit unit) throws InterruptedException {
        return getOrCreateRateLimiter(clientId).tryAcquire(timeout, unit);
    }
    
    /**
     * Set a custom rate limit for a specific client.
     * 
     * @param clientId The client ID to set the rate limit for
     * @param permitsPerSecond The number of permits per second to allow
     */
    public void setRate(String clientId, double permitsPerSecond) {
        rateLimiters.compute(clientId, (k, v) -> {
            if (v == null) {
                return RateLimiter.create(permitsPerSecond);
            } else {
                v.setRate(permitsPerSecond);
                return v;
            }
        });
        logger.info("Set rate limit for client {} to {} requests/second", clientId, permitsPerSecond);
    }
    
    /**
     * Remove rate limiting for a specific client.
     * 
     * @param clientId The client ID to remove the rate limit for
     */
    public void removeRateLimit(String clientId) {
        rateLimiters.remove(clientId);
        logger.info("Removed rate limit for client {}", clientId);
    }
    
    /**
     * Get the current rate limit for a client.
     * 
     * @param clientId The client ID to get the rate limit for
     * @return The current rate limit in permits per second, or -1 if no rate limit is set
     */
    public double getRate(String clientId) {
        RateLimiter rateLimiter = rateLimiters.get(clientId);
        return rateLimiter != null ? rateLimiter.getRate() : -1;
    }
    
    /**
     * Get or create a rate limiter for the specified client.
     * 
     * @param clientId The client ID to get or create a rate limiter for
     * @return The rate limiter for the client
     */
    private RateLimiter getOrCreateRateLimiter(String clientId) {
        return rateLimiters.computeIfAbsent(clientId, k -> {
            logger.debug("Creating rate limiter for client {} with rate {}/second", 
                clientId, defaultPermitsPerSecond);
            return RateLimiter.create(defaultPermitsPerSecond, warmupPeriod);
        });
    }
    
    /**
     * Clean up rate limiters for clients that haven't been used in the specified duration.
     * 
     * @param maxIdleTime The maximum idle time before a rate limiter is removed
     */
    public void cleanupIdleRateLimiters(Duration maxIdleTime) {
        // Note: This is a simplified implementation. In a production system, you might want
        // to track last access times and clean up based on that.
        logger.debug("Cleaning up idle rate limiters");
        // In a real implementation, you would track last access times and clean up
        // rate limiters that haven't been used in the specified duration
    }
}
