package com.financial.service;

import akka.Done;
import akka.actor.typed.ActorSystem;
import akka.actor.typed.javadsl.AskPattern;
import akka.cluster.sharding.typed.javadsl.ClusterSharding;
import akka.cluster.sharding.typed.javadsl.EntityRef;
import akka.cluster.sharding.typed.javadsl.EntityTypeKey;
import akka.kafka.ConsumerSettings;
import akka.kafka.Subscriptions;
import akka.kafka.javadsl.Consumer;
import akka.stream.javadsl.Sink;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.financial.actor.AccountActor;
import com.financial.model.Transaction;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

public class TransactionProcessor {
    private static final Logger log = LoggerFactory.getLogger(TransactionProcessor.class);
    
    private final ActorSystem<?> system;
    private final ClusterSharding sharding;
    private final EntityTypeKey<AccountActor.Command> entityKey;
    private final String bootstrapServers;
    private final String groupId;
    private final String topic;
    private final ObjectMapper mapper = new ObjectMapper();

    public TransactionProcessor(
        ActorSystem<?> system,
        ClusterSharding sharding,
        EntityTypeKey<AccountActor.Command> entityKey,
        String bootstrapServers,
        String groupId,
        String topic
    ) {
        this.system = system;
        this.sharding = sharding;
        this.entityKey = entityKey;
        this.bootstrapServers = bootstrapServers;
        this.groupId = groupId;
        this.topic = topic;
    }

    public void start() {
        log.info("Starting transaction processor");
        
        ConsumerSettings<String, String> consumerSettings = ConsumerSettings
                .create(system, new StringDeserializer(), new StringDeserializer())
                .withBootstrapServers(bootstrapServers)
                .withGroupId(groupId)
                .withProperty(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        Consumer.committableSource(consumerSettings, Subscriptions.topics(topic))
                .mapAsync(1, msg -> {
                    try {
                        String message = msg.record().value();
                        Transaction transaction = mapper.readValue(message, Transaction.class);
                        log.info("Processing transaction from Kafka: {}", transaction.getId());

                        return processTransaction(transaction)
                                .thenApply(done -> msg.committableOffset())
                                .exceptionally(e -> {
                                    log.error("Error processing transaction: {}", e.getMessage(), e);
                                    return msg.committableOffset();
                                });
                    } catch (Exception e) {
                        log.error("Error processing message: {}", e.getMessage(), e);
                        return java.util.concurrent.CompletableFuture.completedFuture(msg.committableOffset());
                    }
                })
                .mapAsync(1, offset -> {
                    log.debug("Committing offset: {}", offset);
                    return offset.commitJavadsl();
                })
                .runWith(Sink.ignore(), system);
    }

    private CompletionStage<Done> processTransaction(Transaction transaction) {
        log.info("Processing transaction: {}", transaction.getId());

        EntityRef<AccountActor.Command> fromEntity = sharding.entityRefFor(entityKey, transaction.getFromAccountId());
        return AskPattern.<AccountActor.Command, AccountActor.Response>ask(
            fromEntity,
            replyTo -> new AccountActor.ProcessTransaction(transaction, replyTo),
            Duration.ofSeconds(5),
            system.scheduler()
        ).thenApply(response -> {
            if (response instanceof AccountActor.TransactionResponse txResponse) {
                if (txResponse.isSuccess()) {
                    log.info("Transaction processed successfully: {}", txResponse.getTransactionId());
                } else {
                    log.warn("Transaction failed: {}", txResponse.getMessage());
                }
            }
            return Done.done();
        });
    }
}
