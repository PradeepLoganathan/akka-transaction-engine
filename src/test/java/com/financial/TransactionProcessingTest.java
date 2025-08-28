package com.financial;

import akka.actor.testkit.typed.javadsl.TestKitJunitResource;
import akka.actor.testkit.typed.javadsl.TestProbe;
import akka.actor.typed.ActorRef;
import com.financial.actor.AccountActor;
import com.financial.model.Account;
import com.financial.model.Transaction;
import org.junit.ClassRule;
import org.junit.Test;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.*;

public class TransactionProcessingTest {

    @ClassRule
    public static final TestKitJunitResource testKit = new TestKitJunitResource();

    @Test
    public void testAccountCreation() {
        // Create a test probe
        TestProbe<AccountActor.Response> probe = testKit.createTestProbe(AccountActor.Response.class);
        
        // Create an account actor
        ActorRef<AccountActor.Command> accountActor = testKit.spawn(AccountActor.create("test-account-1"));
        
        // Send create account command
        accountActor.tell(new AccountActor.CreateAccount("ACC123", "Test User", "USD", probe.getRef()));
        
        // Expect a response
        AccountActor.AccountResponse response = (AccountActor.AccountResponse) probe.receiveMessage(Duration.ofSeconds(3));
        
        // Verify the response
        assertNotNull(response.getAccount());
        assertEquals("ACC123", response.getAccount().getAccountNumber());
        assertEquals(0, response.getAccount().getBalance().compareTo(BigDecimal.ZERO));
    }

    @Test
    public void testTransactionProcessing() throws Exception {
        // Create test probes
        TestProbe<AccountActor.Response> probe1 = testKit.createTestProbe(AccountActor.Response.class);
        TestProbe<AccountActor.Response> probe2 = testKit.createTestProbe(AccountActor.Response.class);
        
        // Create two account actors
        ActorRef<AccountActor.Command> account1 = testKit.spawn(AccountActor.create("account-1"));
        ActorRef<AccountActor.Command> account2 = testKit.spawn(AccountActor.create("account-2"));
        
        // Create accounts
        account1.tell(new AccountActor.CreateAccount("ACC1", "User 1", "USD", probe1.getRef()));
        AccountActor.AccountResponse response1 = (AccountActor.AccountResponse) probe1.receiveMessage(Duration.ofSeconds(3));
        
        account2.tell(new AccountActor.CreateAccount("ACC2", "User 2", "USD", probe2.getRef()));
        AccountActor.AccountResponse response2 = (AccountActor.AccountResponse) probe2.receiveMessage(Duration.ofSeconds(3));
        
        // Create a transaction
        Transaction transaction = Transaction.builder()
                .id(UUID.randomUUID().toString())
                .fromAccountId(response1.getAccount().getId())
                .toAccountId(response2.getAccount().getId())
                .amount(new BigDecimal("100.00"))
                .currency("USD")
                .description("Test transfer")
                .build();
        
        // Process the transaction
        account1.tell(new AccountActor.ProcessTransaction(transaction, probe1.getRef()));
        
        // Verify the transaction was processed
        AccountActor.TransactionResponse txResponse = (AccountActor.TransactionResponse) probe1.receiveMessage(Duration.ofSeconds(3));
        assertTrue(txResponse.isSuccess());
        
        // Verify account balances
        account1.tell(new AccountActor.GetAccount(probe1.getRef()));
        account2.tell(new AccountActor.GetAccount(probe2.getRef()));
        
        AccountActor.AccountResponse account1Response = (AccountActor.AccountResponse) probe1.receiveMessage(Duration.ofSeconds(3));
        AccountActor.AccountResponse account2Response = (AccountActor.AccountResponse) probe2.receiveMessage(Duration.ofSeconds(3));
        
        // Verify the transaction was applied correctly
        assertEquals(0, account1Response.getAccount().getBalance().compareTo(new BigDecimal("-100.00")));
        assertEquals(0, account2Response.getAccount().getBalance().compareTo(new BigDecimal("100.00")));
    }
}
