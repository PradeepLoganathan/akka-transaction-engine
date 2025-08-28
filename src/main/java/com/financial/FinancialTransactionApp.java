package com.financial;

import akka.actor.typed.ActorRef;
import akka.actor.typed.ActorSystem;
import akka.actor.typed.Behavior;
import akka.actor.typed.javadsl.Behaviors;
import akka.cluster.sharding.typed.javadsl.ClusterSharding;
import akka.cluster.sharding.typed.javadsl.Entity;
import akka.cluster.sharding.typed.javadsl.EntityTypeKey;
import akka.cluster.typed.ClusterSingleton;
import akka.cluster.typed.SingletonActor;
import akka.http.javadsl.Http;
import akka.http.javadsl.ServerBinding;
import akka.http.javadsl.server.Route;
import akka.actor.typed.javadsl.Adapter;
import com.financial.actor.AccountActor;
import com.financial.service.TransactionProcessor;
import com.financial.health.HealthCheckRoutes;
import com.financial.http.AccountRoutes;
import com.financial.http.TransactionRoutes;
import com.financial.config.MonitoringConfig;
import com.typesafe.config.Config;
import com.typesafe.config.ConfigFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class FinancialTransactionApp {
    private static final Logger log = LoggerFactory.getLogger(FinancialTransactionApp.class);
    private static final String ACCOUNT_ACTOR = "Account";

    public static void main(String[] args) {
        // Load configuration
        Config config = ConfigFactory.load();
        
        // Create the ActorSystem
        ActorSystem<Void> system = ActorSystem.create(
                Behaviors.setup(context -> Behaviors.empty()),
                "FinancialTransactionSystem",
                config
        );

        try {
            // Initialize Cluster Sharding
            ClusterSharding sharding = ClusterSharding.get(system);
            
            // Register the Account actor as a sharded entity
            EntityTypeKey<AccountActor.Command> accountEntityKey = EntityTypeKey.create(AccountActor.Command.class, ACCOUNT_ACTOR);
            sharding.init(
                Entity.of(
                    accountEntityKey,
                    entityContext -> AccountActor.create(entityContext.getEntityId())
                )
            );

            // Start monitoring/management
            new MonitoringConfig(system);

            // Start the transaction processor
            String bootstrapServers = config.getString("kafka.bootstrap-servers");
            String groupId = config.getString("kafka.group-id");
            String topic = config.getString("kafka.topic");
            
            TransactionProcessor transactionProcessor = new TransactionProcessor(
                system,
                sharding,
                accountEntityKey,
                bootstrapServers,
                groupId,
                topic
            );
            transactionProcessor.start();

            // Start HTTP server with routes
            HealthCheckRoutes health = new HealthCheckRoutes(system);
            AccountRoutes accounts = new AccountRoutes(system, sharding, accountEntityKey);
            TransactionRoutes transactions = new TransactionRoutes(system, sharding, accountEntityKey);

            Route routes = health.routes().orElse(accounts.routes()).orElse(transactions.routes());
            Http.get(Adapter.toClassic(system))
                .newServerAt("0.0.0.0", 8080)
                .bind(routes)
                .whenComplete((binding, ex) -> {
                    if (ex == null) {
                        log.info("HTTP server started at {}", binding.localAddress());
                    } else {
                        log.error("Failed to bind HTTP server", ex);
                        system.terminate();
                    }
                });

            log.info("Financial Transaction Application started");
            
        } catch (Exception e) {
            log.error("Error starting Financial Transaction Application", e);
            system.terminate();
        }
    }
}
