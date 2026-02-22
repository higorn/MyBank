package com.mybank.transactionapi.validation;

/**
 * Result of validating a TransactionRequest.
 */
public record ValidationResult(boolean valid, String errorMessage) {

    public static ValidationResult success() {
        return new ValidationResult(true, null);
    }

    public static ValidationResult failure(String errorMessage) {
        return new ValidationResult(false, errorMessage);
    }
}
