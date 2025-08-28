package com.financial.health;

import akka.actor.typed.ActorSystem;
import akka.cluster.typed.Cluster;
import akka.http.javadsl.model.StatusCodes;
import akka.http.javadsl.marshallers.jackson.Jackson;
import akka.http.javadsl.server.AllDirectives;
import akka.http.javadsl.server.Route;
import akka.util.Timeout;
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.Value;

import java.time.Duration;
import java.util.concurrent.CompletionStage;

public class HealthCheckRoutes extends AllDirectives {
    private final ActorSystem<?> system;
    private final Cluster cluster;
    private final Timeout timeout = Timeout.create(Duration.ofSeconds(5));

    public HealthCheckRoutes(ActorSystem<?> system) {
        this.system = system;
        this.cluster = Cluster.get(system);
    }

    public Route routes() {
        return pathPrefix("health", () ->
                concat(
                        path("ready", this::ready),
                        path("alive", this::alive),
                        path("cluster", this::clusterState)
                )
        );
    }

    private Route ready() {
        // Check if the service is ready to handle requests
        // Add more sophisticated checks as needed
        boolean isReady = true;
        
        if (isReady) return complete("OK");
        return complete(StatusCodes.SERVICE_UNAVAILABLE, "Service Unavailable");
    }

    private Route alive() {
        // Simple liveness check
        return complete("OK");
    }

    private Route clusterState() {
        // Return detailed cluster state information
        int memberCount = (int) java.util.stream.StreamSupport.stream(cluster.state().getMembers().spliterator(), false).count();
        int unreachableCount = (int) java.util.stream.StreamSupport.stream(cluster.state().getUnreachable().spliterator(), false).count();
        ClusterState state = new ClusterState(
                cluster.selfMember().address().toString(),
                cluster.selfMember().status().toString(),
                memberCount,
                unreachableCount
        );
        
        return completeOK(state, Jackson.marshaller());
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class ClusterState {
        private String node;
        private String status;
        private int memberCount;
        private int unreachableCount;
    }
}
