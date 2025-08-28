package com.financial.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Transaction {
    private String id;
    private String fromAccountId;
    private String toAccountId;
    private BigDecimal amount;
    private String currency;
    private TransactionStatus status;
    private Instant timestamp;
    private String description;
    private String referenceId;
    
    public static Transaction createNew(String fromAccountId, String toAccountId, 
                                      BigDecimal amount, String currency, String description) {
        return Transaction.builder()
                .id(UUID.randomUUID().toString())
                .fromAccountId(fromAccountId)
                .toAccountId(toAccountId)
                .amount(amount)
                .currency(currency)
                .status(TransactionStatus.PENDING)
                .timestamp(Instant.now())
                .description(description)
                .build();
    }
    
    public enum TransactionStatus {
        PENDING,
        PROCESSING,
        COMPLETED,
        FAILED,
        CANCELLED
    }
}
