package com.financial.ratelimit;

import akka.actor.testkit.typed.javadsl.TestKitJunitResource;
import akka.actor.typed.ActorSystem;
import org.junit.Before;
import org.junit.ClassRule;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.*;
import static org.awaitility.Awaitility.await;

public class RateLimiterTest {
    private static final Logger logger = LoggerFactory.getLogger(RateLimiterTest.class);
    
    @ClassRule
    public static final TestKitJunitResource testKit = new TestKitJunitResource();
    
    private RateLimiterManager rateLimiter;
    private ActorSystem<?> system;
    
    @Before
    public void setup() {
        system = testKit.system();
        // Create a rate limiter with 10 permits per second and 1 second warmup
        rateLimiter = new RateLimiterManager(system, 10.0, Duration.ofSeconds(1));
    }
    
    @Test
    public void testRateLimiting() {
        String clientId = "test-client";
        
        // First 10 requests should be allowed immediately
        for (int i = 0; i < 10; i++) {
            assertTrue("Request " + i + " should be allowed", 
                      rateLimiter.tryAcquire(clientId));
        }
        
        // Next request should be rate limited
        assertFalse("Request should be rate limited", 
                   rateLimiter.tryAcquire(clientId));
    }
    
    @Test
    public void testRateLimitingWithWait() throws InterruptedException {
        String clientId = "test-wait-client";
        
        // First request should be allowed immediately
        assertTrue(rateLimiter.tryAcquire(clientId));
        
        // Next request with a short timeout should be allowed after a short wait
        long startTime = System.nanoTime();
        assertTrue(rateLimiter.tryAcquire(clientId, 200, TimeUnit.MILLISECONDS));
        long duration = System.nanoTime() - startTime;
        
        // Should have waited approximately 100ms (1/10th of a second)
        assertTrue("Should have waited approximately 100ms", 
                  duration >= TimeUnit.MILLISECONDS.toNanos(80) && 
                  duration <= TimeUnit.MILLISECONDS.toNanos(300));
    }
    
    @Test
    public void testCustomRateLimit() {
        String clientId = "custom-rate-client";
        double customRate = 2.0; // 2 requests per second
        
        // Set a custom rate limit
        rateLimiter.setRate(clientId, customRate);
        
        // First 2 requests should be allowed immediately
        assertTrue(rateLimiter.tryAcquire(clientId));
        assertTrue(rateLimiter.tryAcquire(clientId));
        
        // Next request should be rate limited
        assertFalse(rateLimiter.tryAcquire(clientId));
        
        // After waiting 500ms, should be able to make another request
        sleep(600);
        assertTrue(rateLimiter.tryAcquire(clientId));
    }
    
    @Test
    public void testRemoveRateLimit() {
        String clientId = "remove-limit-client";
        
        // Set a very restrictive rate limit
        rateLimiter.setRate(clientId, 1.0);
        
        // First request should be allowed
        assertTrue(rateLimiter.tryAcquire(clientId));
        
        // Second request should be rate limited
        assertFalse(rateLimiter.tryAcquire(clientId));
        
        // Remove the rate limit
        rateLimiter.removeRateLimit(clientId);
        
        // Now requests should be allowed immediately again
        assertTrue(rateLimiter.tryAcquire(clientId));
        assertTrue(rateLimiter.tryAcquire(clientId));
    }
    
    @Test
    public void testConcurrentRateLimiting() throws InterruptedException {
        String clientId = "concurrent-client";
        int numThreads = 10;
        int requestsPerThread = 5;
        int totalRequests = numThreads * requestsPerThread;
        
        // Set a rate limit that allows all requests to complete eventually
        rateLimiter.setRate(clientId, totalRequests);
        
        ExecutorService executor = Executors.newFixedThreadPool(numThreads);
        CountDownLatch latch = new CountDownLatch(totalRequests);
        AtomicInteger successCount = new AtomicInteger(0);
        AtomicInteger failureCount = new AtomicInteger(0);
        
        // Submit tasks from multiple threads
        for (int i = 0; i < totalRequests; i++) {
            executor.submit(() -> {
                try {
                    if (rateLimiter.tryAcquire(clientId, 5, TimeUnit.SECONDS)) {
                        successCount.incrementAndGet();
                    } else {
                        failureCount.incrementAndGet();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    failureCount.incrementAndGet();
                } finally {
                    latch.countDown();
                }
            });
        }
        
        // Wait for all tasks to complete
        latch.await(10, TimeUnit.SECONDS);
        executor.shutdown();
        
        // All requests should have succeeded with the high rate limit
        assertEquals("All requests should have succeeded", 
                    totalRequests, successCount.get());
        assertEquals("No requests should have failed", 
                    0, failureCount.get());
    }
    
    private void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Test interrupted", e);
        }
    }
}
