package com.financial.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Currency;
import java.util.UUID;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Account {
    private String id;
    private String accountNumber;
    private String accountHolderName;
    private BigDecimal balance;
    private Currency currency;
    private AccountStatus status;
    private Instant createdAt;
    private Instant updatedAt;
    
    public static Account createNew(String accountNumber, String accountHolderName, Currency currency) {
        return Account.builder()
                .id(UUID.randomUUID().toString())
                .accountNumber(accountNumber)
                .accountHolderName(accountHolderName)
                .balance(BigDecimal.ZERO)
                .currency(currency)
                .status(AccountStatus.ACTIVE)
                .createdAt(Instant.now())
                .updatedAt(Instant.now())
                .build();
    }
    
    public enum AccountStatus {
        ACTIVE,
        SUSPENDED,
        CLOSED
    }
}
