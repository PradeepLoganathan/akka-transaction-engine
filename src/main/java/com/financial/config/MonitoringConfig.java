package com.financial.config;

import akka.actor.typed.ActorSystem;
import akka.management.cluster.bootstrap.ClusterBootstrap;
import akka.management.javadsl.AkkaManagement;
import akka.management.cluster.scaladsl.ClusterHttpManagementRoutes;
import io.prometheus.client.CollectorRegistry;
import io.prometheus.client.hotspot.DefaultExports;
import io.prometheus.client.hotspot.StandardExports;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class MonitoringConfig {
    private static final Logger log = LoggerFactory.getLogger(MonitoringConfig.class);
    private final ActorSystem<?> system;
    private final CollectorRegistry prometheusRegistry;

    public MonitoringConfig(ActorSystem<?> system) {
        this.system = system;
        this.prometheusRegistry = new CollectorRegistry(true);
        initialize();
    }

    private void initialize() {
        // Initialize Prometheus metrics
        DefaultExports.initialize();
        new StandardExports().register(prometheusRegistry);
        
        // Initialize Akka Management
        AkkaManagement.get(system).start();
        
        // Initialize Cluster Bootstrap
        ClusterBootstrap.get(system).start();
        
        // Log startup
        log.info("Monitoring and management endpoints initialized");
    }
    
    public CollectorRegistry getPrometheusRegistry() {
        return prometheusRegistry;
    }
    
    public void shutdown() {
        try {
            AkkaManagement.get(system).stop();
            log.info("Monitoring and management endpoints stopped");
        } catch (Exception e) {
            log.error("Error shutting down monitoring", e);
        }
    }
}
