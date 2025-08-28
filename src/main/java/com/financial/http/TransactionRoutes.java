package com.financial.http;

import akka.actor.typed.ActorSystem;
import akka.actor.typed.javadsl.AskPattern;
import akka.cluster.sharding.typed.javadsl.ClusterSharding;
import akka.cluster.sharding.typed.javadsl.EntityRef;
import akka.cluster.sharding.typed.javadsl.EntityTypeKey;
import akka.http.javadsl.marshallers.jackson.Jackson;
import akka.http.javadsl.model.StatusCodes;
import akka.http.javadsl.server.AllDirectives;
import akka.http.javadsl.server.Route;
import akka.http.javadsl.server.PathMatchers;
import com.financial.actor.AccountActor;
import com.financial.model.Transaction;

import java.time.Duration;
import java.util.concurrent.CompletionStage;

public class TransactionRoutes extends AllDirectives {
    private final ActorSystem<?> system;
    private final ClusterSharding sharding;
    private final EntityTypeKey<AccountActor.Command> entityKey;
    private final Duration askTimeout = Duration.ofSeconds(5);

    public TransactionRoutes(ActorSystem<?> system, ClusterSharding sharding, EntityTypeKey<AccountActor.Command> entityKey) {
        this.system = system;
        this.sharding = sharding;
        this.entityKey = entityKey;
    }

    public Route routes() {
        return pathPrefix("api", () ->
            pathPrefix("transactions", () ->
                pathEnd(() -> post(() -> entity(Jackson.unmarshaller(Transaction.class), tx -> {
                    // Route to the source account actor for processing
                    EntityRef<AccountActor.Command> entity = sharding.entityRefFor(entityKey, tx.getFromAccountId());
                    CompletionStage<AccountActor.Response> fut = AskPattern.ask(
                        entity,
                        replyTo -> new AccountActor.ProcessTransaction(tx, replyTo),
                        askTimeout,
                        system.scheduler()
                    );
                    return onSuccess(fut, resp -> {
                        if (resp instanceof AccountActor.TransactionResponse tr) {
                            return completeOK(tr, Jackson.marshaller());
                        } else {
                            return complete(StatusCodes.INTERNAL_SERVER_ERROR, new ErrorResponse("Unexpected response"), Jackson.marshaller());
                        }
                    });
                })))
            )
        );
    }

    public static class ErrorResponse {
        public final String error;
        public ErrorResponse(String error) { this.error = error; }
    }
}
