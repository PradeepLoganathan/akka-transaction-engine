package com.financial.circuitbreaker;

import akka.actor.typed.ActorSystem;
import akka.actor.typed.javadsl.Behaviors;
import akka.actor.typed.javadsl.Adapter;
import akka.actor.typed.javadsl.AskPattern;
import akka.pattern.CircuitBreaker;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Manages circuit breakers for external service calls.
 * Implements the circuit breaker pattern to handle failures gracefully
 * and prevent cascading failures in distributed systems.
 */
public class CircuitBreakerManager {
    private static final Logger logger = LoggerFactory.getLogger(CircuitBreakerManager.class);
    
    // Default circuit breaker settings
    private static final int MAX_FAILURES = 5;
    private static final Duration CALL_TIMEOUT = Duration.ofSeconds(5);
    private static final Duration RESET_TIMEOUT = Duration.ofSeconds(30);
    
    private final Map<String, CircuitBreaker> circuitBreakers = new ConcurrentHashMap<>();
    private final akka.actor.ActorSystem classicSystem;
    
    public CircuitBreakerManager(ActorSystem<?> system) {
        this.classicSystem = Adapter.toClassic(system);
    }
    
    /**
     * Get or create a circuit breaker for the specified service.
     * 
     * @param serviceName The name of the service to get a circuit breaker for
     * @return The circuit breaker instance
     */
    public CircuitBreaker getCircuitBreaker(String serviceName) {
        return circuitBreakers.computeIfAbsent(serviceName, this::createCircuitBreaker);
    }
    
    // Using errorHandler version for Java-friendly API
    
    /**
     * Execute a call with circuit breaker protection and custom error handling.
     * 
     * @param <T> The return type of the call
     * @param serviceName The name of the service being called
     * @param call The call to execute
     * @param errorHandler Function to handle errors and provide a fallback
     * @return A CompletionStage that will complete with the call result or fallback
     */
    public <T> CompletionStage<T> withCircuitBreaker(
            String serviceName,
            CompletionStage<T> call,
            java.util.function.Function<Throwable, T> errorHandler) {
                
        CircuitBreaker circuitBreaker = getCircuitBreaker(serviceName);
        
        return circuitBreaker.callWithCircuitBreakerCS(() -> call)
            .exceptionally(errorHandler::apply);
    }

    // Convenience overload to avoid generic ambiguity for String fallbacks
    public CompletionStage<String> withCircuitBreaker(
            String serviceName,
            CompletionStage<String> call,
            String fallback) {
        return withCircuitBreaker(serviceName, call, (java.util.function.Function<Throwable, String>) (t -> fallback));
    }
    
    /**
     * Create a new circuit breaker instance with default settings.
     */
    private CircuitBreaker createCircuitBreaker(String serviceName) {
        return new CircuitBreaker(
            classicSystem.dispatcher(),
            classicSystem.scheduler(),
            MAX_FAILURES,
            CALL_TIMEOUT,
            RESET_TIMEOUT
        )
        .onOpen(new scala.runtime.AbstractFunction0<scala.runtime.BoxedUnit>() {
            @Override public scala.runtime.BoxedUnit apply() {
                logger.warn("Circuit breaker for service '{}' is now OPEN", serviceName);
                return scala.runtime.BoxedUnit.UNIT;
            }
        })
        .onHalfOpen(new scala.runtime.AbstractFunction0<scala.runtime.BoxedUnit>() {
            @Override public scala.runtime.BoxedUnit apply() {
                logger.info("Circuit breaker for service '{}' is now HALF-OPEN", serviceName);
                return scala.runtime.BoxedUnit.UNIT;
            }
        })
        .onClose(new scala.runtime.AbstractFunction0<scala.runtime.BoxedUnit>() {
            @Override public scala.runtime.BoxedUnit apply() {
                logger.info("Circuit breaker for service '{}' is now CLOSED", serviceName);
                return scala.runtime.BoxedUnit.UNIT;
            }
        });
    }
    
    /**
     * Get the current state of a circuit breaker.
     */
    public boolean isCircuitBreakerOpen(String serviceName) {
        CircuitBreaker cb = circuitBreakers.get(serviceName);
        return cb != null && cb.isOpen();
    }
    
    /**
     * Reset a circuit breaker.
     */
    public void resetCircuitBreaker(String serviceName) {
        CircuitBreaker cb = circuitBreakers.get(serviceName);
        if (cb != null) {
            circuitBreakers.put(serviceName, createCircuitBreaker(serviceName));
            logger.info("Circuit breaker for service '{}' has been reset", serviceName);
        }
    }
}
