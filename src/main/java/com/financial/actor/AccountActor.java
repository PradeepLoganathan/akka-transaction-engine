package com.financial.actor;

import akka.actor.typed.ActorRef;
import akka.actor.typed.Behavior;
import akka.actor.typed.javadsl.*;
import akka.persistence.typed.PersistenceId;
import akka.persistence.typed.javadsl.*;
import com.financial.model.Account;
import com.financial.model.Transaction;
import com.financial.validation.TransactionValidator;
import lombok.AllArgsConstructor;
import lombok.Getter;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.HashSet;
import java.util.Set;
import java.util.function.Consumer;
import java.util.UUID;

public class AccountActor extends EventSourcedBehavior<AccountActor.Command, AccountActor.Event, AccountActor.AccountState> {

    public interface Command {}
    public interface Event {}

    // Commands
    @AllArgsConstructor
    public static final class CreateAccount implements Command {
        public final String accountId;
        public final String accountNumber;
        public final String accountHolderName;
        public final String currency;
        public final BigDecimal initialBalance;
        public final ActorRef<Response> replyTo;
        // Backward-compatible constructor for tests and simple usage
        public CreateAccount(String accountNumber, String accountHolderName, String currency, ActorRef<Response> replyTo) {
            this(UUID.randomUUID().toString(), accountNumber, accountHolderName, currency, BigDecimal.ZERO, replyTo);
        }
    }

    @AllArgsConstructor
    public static final class ProcessTransaction implements Command {
        public final Transaction transaction;
        public final ActorRef<Response> replyTo;
    }

    @AllArgsConstructor
    public static final class GetAccount implements Command {
        public final ActorRef<Response> replyTo;
    }

    // Events
    @AllArgsConstructor
    public static final class AccountCreated implements Event {
        public final String accountId;
        public final String accountNumber;
        public final String accountHolderName;
        public final String currency;
        public final BigDecimal initialBalance;
        public final Instant timestamp;
    }

    @AllArgsConstructor
    public static final class TransactionProcessed implements Event {
        public final String transactionId;
        public final String fromAccountId;
        public final String toAccountId;
        public final BigDecimal amount;
        public final Instant timestamp;
    }

    // State
    @Getter
    @AllArgsConstructor
    public static final class AccountState {
        private Account account;
        private BigDecimal balance;
        private final Set<String> processedTransactionIds;

        public AccountState() {
            this.account = null;
            this.balance = BigDecimal.ZERO;
            this.processedTransactionIds = new HashSet<>();
        }

        public AccountState(Account account, BigDecimal balance) {
            this.account = account;
            this.balance = balance;
            this.processedTransactionIds = new HashSet<>();
        }

        public AccountState applyEvent(Event event) {
            if (event instanceof AccountCreated created) {
                this.account = new Account(
                    created.accountId,
                    created.accountNumber,
                    created.accountHolderName,
                    created.initialBalance != null ? created.initialBalance : BigDecimal.ZERO,
                    java.util.Currency.getInstance(created.currency),
                    Account.AccountStatus.ACTIVE,
                    created.timestamp,
                    created.timestamp
                );
                this.balance = created.initialBalance != null ? created.initialBalance : BigDecimal.ZERO;
            } else if (event instanceof TransactionProcessed processed) {
                // Track the processed transaction ID
                this.processedTransactionIds.add(processed.transactionId);
                
                // Update the balance
                if (processed.fromAccountId.equals(account.getId())) {
                    this.balance = balance.subtract(processed.amount);
                } else if (processed.toAccountId.equals(account.getId())) {
                    this.balance = balance.add(processed.amount);
                }
                
                // Update the account with new balance and timestamp
                this.account = new Account(
                    account.getId(),
                    account.getAccountNumber(),
                    account.getAccountHolderName(),
                    this.balance,
                    account.getCurrency(),
                    account.getStatus(),
                    account.getCreatedAt(),
                    processed.timestamp
                );
            }
            return this;
        }
    }

    // Responses
    public interface Response {}
    
    @AllArgsConstructor
    @Getter
    public static final class AccountResponse implements Response {
        public final Account account;
        public final String message;
    }

    @AllArgsConstructor
    @Getter
    public static final class TransactionResponse implements Response {
        public final String transactionId;
        public final boolean success;
        public final String message;
    }

    private final String accountId;
    private final ActorContext<Command> context;
    private final TransactionValidator transactionValidator;

    public static Behavior<Command> create(String accountId) {
        return Behaviors.setup(context -> new AccountActor(accountId, context));
    }

    private AccountActor(String accountId, ActorContext<Command> context) {
        super(PersistenceId.of("Account", accountId));
        this.accountId = accountId;
        this.context = context;
        this.transactionValidator = new TransactionValidator();
    }

    @Override
    public AccountState emptyState() {
        return new AccountState();
    }

    @Override
    public CommandHandler<Command, Event, AccountState> commandHandler() {
        return newCommandHandlerBuilder()
                .forAnyState()
                .onCommand(CreateAccount.class, this::handleCreateAccount)
                .onCommand(ProcessTransaction.class, this::handleProcessTransaction)
                .onCommand(GetAccount.class, this::handleGetAccount)
                .build();
    }
    
    private boolean isDuplicateTransaction(AccountState state, String transactionId) {
        return state.getProcessedTransactionIds().contains(transactionId);
    }

    private Effect<Event, AccountState> handleCreateAccount(AccountState state, CreateAccount cmd) {
        if (state.getAccount() != null) {
            cmd.replyTo.tell(new AccountResponse(null, "Account already exists"));
            return Effect().none();
        }

        String newAccountId = cmd.accountId;
        return Effect()
                .persist(new AccountCreated(
                        newAccountId,
                        cmd.accountNumber,
                        cmd.accountHolderName,
                        cmd.currency,
                        cmd.initialBalance,
                        Instant.now()
                ))
                .thenRun(() -> cmd.replyTo.tell(new AccountResponse(
                        new Account(
                                newAccountId,
                                cmd.accountNumber,
                                cmd.accountHolderName,
                                cmd.initialBalance != null ? cmd.initialBalance : BigDecimal.ZERO,
                                java.util.Currency.getInstance(cmd.currency),
                                Account.AccountStatus.ACTIVE,
                                Instant.now(),
                                Instant.now()
                        ),
                        "Account created successfully"
                )));
    }

    private Effect<Event, AccountState> handleProcessTransaction(AccountState state, ProcessTransaction cmd) {
        if (state.getAccount() == null) {
            return handleTransactionFailure(cmd, "Account not found");
        }
        
        // Check for duplicate transaction
        if (isDuplicateTransaction(state, cmd.transaction.getId())) {
            return handleDuplicateTransaction(cmd);
        }
        
        // Validate transaction
        TransactionValidator.ValidationResult validationResult = 
            transactionValidator.validate(cmd.transaction, state.getAccount());
            
        if (!validationResult.isValid()) {
            return handleTransactionFailure(cmd, validationResult.getErrorMessage());
        }
        
        // If this is a debit transaction, check if we can reserve the funds
        if (cmd.transaction.getFromAccountId().equals(accountId)) {
            if (state.getBalance().compareTo(cmd.transaction.getAmount()) < 0) {
                return handleTransactionFailure(cmd, "Insufficient funds");
            }
        }

        return Effect()
                .persist(new TransactionProcessed(
                        cmd.transaction.getId(),
                        cmd.transaction.getFromAccountId(),
                        cmd.transaction.getToAccountId(),
                        cmd.transaction.getAmount(),
                        Instant.now()
                ))
                .thenRun(() -> cmd.replyTo.tell(new TransactionResponse(
                        cmd.transaction.getId(),
                        true,
                        "Transaction processed successfully"
                )));
    }

    private Effect<Event, AccountState> handleGetAccount(AccountState state, GetAccount cmd) {
        cmd.replyTo.tell(new AccountResponse(
                state.getAccount(),
                state.getAccount() != null ? "" : "Account not found"
        ));
        return Effect().none();
    }
    
    private Effect<Event, AccountState> handleTransactionFailure(ProcessTransaction cmd, String errorMessage) {
        cmd.replyTo.tell(new TransactionResponse(
                cmd.transaction.getId(),
                false,
                errorMessage
        ));
        return Effect().none();
    }
    
    private Effect<Event, AccountState> handleDuplicateTransaction(ProcessTransaction cmd) {
        cmd.replyTo.tell(new TransactionResponse(
                cmd.transaction.getId(),
                true,
                "Transaction already processed"
        ));
        return Effect().none();
    }
    
    // Compensation logic for failed transactions
    private void compensateTransaction(Transaction transaction, AccountState state, Consumer<String> onComplete) {
        // In a real implementation, this would handle compensating transactions
        // For example, if a transaction fails after debiting but before crediting,
        // we would credit back the amount here
        
        // Log the compensation for auditing
        context.getLog().info("Compensating for failed transaction: {}", transaction.getId());
        
        // In a real system, you would persist this compensation
        // For now, we'll just log it and complete
        onComplete.accept("Compensation completed for transaction: " + transaction.getId());
    }

    @Override
    public EventHandler<AccountState, Event> eventHandler() {
        return newEventHandlerBuilder()
                .forAnyState()
                .onEvent(AccountCreated.class, AccountState::applyEvent)
                .onEvent(TransactionProcessed.class, AccountState::applyEvent)
                .build();
    }
}
