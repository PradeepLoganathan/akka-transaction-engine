package com.financial.http;

import akka.actor.typed.ActorRef;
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
import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.financial.actor.AccountActor;
import com.financial.model.Account;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.concurrent.CompletionStage;

public class AccountRoutes extends AllDirectives {
    private final ActorSystem<?> system;
    private final ClusterSharding sharding;
    private final EntityTypeKey<AccountActor.Command> entityKey;
    private final Duration askTimeout = Duration.ofSeconds(5);

    public AccountRoutes(ActorSystem<?> system, ClusterSharding sharding, EntityTypeKey<AccountActor.Command> entityKey) {
        this.system = system;
        this.sharding = sharding;
        this.entityKey = entityKey;
    }

    public Route routes() {
        return pathPrefix("api", () ->
            pathPrefix("accounts", () -> concat(
                // POST /api/accounts
                pathEnd(() -> post(() -> entity(Jackson.unmarshaller(CreateAccountRequest.class), req -> {
                    EntityRef<AccountActor.Command> entity = sharding.entityRefFor(entityKey, req.accountId);
                    CompletionStage<AccountActor.Response> fut = AskPattern.ask(
                        entity,
                        replyTo -> new AccountActor.CreateAccount(
                            req.accountId,
                            req.accountNumber,
                            req.accountHolderName,
                            req.currency,
                            req.initialBalance,
                            replyTo
                        ),
                        askTimeout,
                        system.scheduler()
                    );
                    return onSuccess(fut, resp -> {
                        if (resp instanceof AccountActor.AccountResponse ar && ar.account != null) {
                            Account account = ar.account;
                            return complete(StatusCodes.CREATED, new AccountResponse(
                                account.getId(),
                                account.getAccountNumber(),
                                account.getAccountHolderName(),
                                account.getBalance(),
                                account.getCurrency().getCurrencyCode(),
                                account.getStatus().name()
                            ), Jackson.marshaller());
                        } else {
                            return complete(StatusCodes.BAD_REQUEST, new ErrorResponse("Account not created: " + (resp instanceof AccountActor.AccountResponse ar ? ar.message : "Unknown")), Jackson.marshaller());
                        }
                    });
                }))),

                // GET /api/accounts/{id}
                path(PathMatchers.segment(), accountId -> get(() -> {
                    EntityRef<AccountActor.Command> entity = sharding.entityRefFor(entityKey, accountId);
                    CompletionStage<AccountActor.Response> fut = AskPattern.ask(
                        entity,
                        replyTo -> new AccountActor.GetAccount(replyTo),
                        askTimeout,
                        system.scheduler()
                    );
                    return onSuccess(fut, resp -> {
                        if (resp instanceof AccountActor.AccountResponse ar && ar.account != null) {
                            Account a = ar.account;
                            return completeOK(
                                new AccountResponse(
                                    a.getId(), a.getAccountNumber(), a.getAccountHolderName(), a.getBalance(), a.getCurrency().getCurrencyCode(), a.getStatus().name()
                                ), Jackson.marshaller());
                        } else {
                            return complete(StatusCodes.NOT_FOUND, new ErrorResponse("Account not found"), Jackson.marshaller());
                        }
                    });
                })),

                // GET /api/accounts/{id}/balance
                path(PathMatchers.segment().slash("balance"), accountId -> get(() -> {
                    EntityRef<AccountActor.Command> entity = sharding.entityRefFor(entityKey, accountId);
                    CompletionStage<AccountActor.Response> fut = AskPattern.ask(
                        entity,
                        replyTo -> new AccountActor.GetAccount(replyTo),
                        askTimeout,
                        system.scheduler()
                    );
                    return onSuccess(fut, resp -> {
                        if (resp instanceof AccountActor.AccountResponse ar && ar.account != null) {
                            return completeOK(new BalanceResponse(ar.account.getBalance()), Jackson.marshaller());
                        } else {
                            return complete(StatusCodes.NOT_FOUND, new ErrorResponse("Account not found"), Jackson.marshaller());
                        }
                    });
                }))
            ))
        );
    }

    public static class CreateAccountRequest {
        public final String accountId;
        public final String accountNumber;
        public final String accountHolderName;
        public final BigDecimal initialBalance;
        public final String currency;

        @JsonCreator
        public CreateAccountRequest(
            @JsonProperty("accountId") String accountId,
            @JsonProperty("accountNumber") String accountNumber,
            @JsonProperty("accountHolderName") String accountHolderName,
            @JsonProperty("initialBalance") BigDecimal initialBalance,
            @JsonProperty("currency") String currency
        ) {
            this.accountId = accountId;
            this.accountNumber = accountNumber;
            this.accountHolderName = accountHolderName;
            this.initialBalance = initialBalance;
            this.currency = currency;
        }
    }

    public static class AccountResponse {
        public final String accountId;
        public final String accountNumber;
        public final String accountHolderName;
        public final BigDecimal balance;
        public final String currency;
        public final String status;

        public AccountResponse(String accountId, String accountNumber, String accountHolderName, BigDecimal balance, String currency, String status) {
            this.accountId = accountId;
            this.accountNumber = accountNumber;
            this.accountHolderName = accountHolderName;
            this.balance = balance;
            this.currency = currency;
            this.status = status;
        }
    }

    public static class BalanceResponse {
        public final BigDecimal balance;
        public BalanceResponse(BigDecimal balance) { this.balance = balance; }
    }

    public static class ErrorResponse {
        public final String error;
        public ErrorResponse(String error) { this.error = error; }
    }
}
