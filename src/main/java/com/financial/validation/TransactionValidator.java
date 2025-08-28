package com.financial.validation;

import com.financial.model.Transaction;
import com.financial.model.Account;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BiFunction;

public class TransactionValidator {
    
    private final List<BiFunction<Transaction, Account, ValidationResult>> validationRules;
    
    public TransactionValidator() {
        this.validationRules = new ArrayList<>();
        initializeDefaultRules();
    }
    
    private void initializeDefaultRules() {
        // Check for positive amount
        addRule((transaction, account) -> 
            transaction.getAmount().compareTo(BigDecimal.ZERO) > 0
                ? ValidationResult.valid()
                : ValidationResult.invalid("Transaction amount must be positive")
        );
        
        // Check if account has sufficient balance for debit transactions
        addRule((transaction, account) -> {
            if (transaction.getFromAccountId().equals(account.getId()) && 
                account.getBalance().compareTo(transaction.getAmount()) < 0) {
                return ValidationResult.invalid("Insufficient funds");
            }
            return ValidationResult.valid();
        });
        
        // Check if account is active
        addRule((transaction, account) -> 
            account.getStatus() == Account.AccountStatus.ACTIVE
                ? ValidationResult.valid()
                : ValidationResult.invalid("Account is not active")
        );
        
        // Check for valid currency
        addRule((transaction, account) -> 
            transaction.getCurrency().equals(account.getCurrency().getCurrencyCode())
                ? ValidationResult.valid()
                : ValidationResult.invalid("Currency mismatch")
        );
    }
    
    public void addRule(BiFunction<Transaction, Account, ValidationResult> rule) {
        validationRules.add(rule);
    }
    
    public ValidationResult validate(Transaction transaction, Account account) {
        for (BiFunction<Transaction, Account, ValidationResult> rule : validationRules) {
            ValidationResult result = rule.apply(transaction, account);
            if (!result.isValid()) {
                return result;
            }
        }
        return ValidationResult.valid();
    }
    
    public static class ValidationResult {
        private final boolean valid;
        private final String errorMessage;
        
        private ValidationResult(boolean valid, String errorMessage) {
            this.valid = valid;
            this.errorMessage = errorMessage;
        }
        
        public static ValidationResult valid() {
            return new ValidationResult(true, null);
        }
        
        public static ValidationResult invalid(String errorMessage) {
            return new ValidationResult(false, errorMessage);
        }
        
        public boolean isValid() {
            return valid;
        }
        
        public String getErrorMessage() {
            return errorMessage;
        }
    }
}
