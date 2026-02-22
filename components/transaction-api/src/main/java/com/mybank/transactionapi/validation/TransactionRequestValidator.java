package com.mybank.transactionapi.validation;

import com.mybank.transactionapi.dto.TransactionRequest;

import java.math.BigDecimal;
import java.util.Set;

/**
 * Validates TransactionRequest per CONTRACTS.md rules.
 */
public class TransactionRequestValidator {

    private static final Set<String> VALID_TYPES = Set.of("TRANSFER", "DEPOSIT", "WITHDRAWAL");

    public ValidationResult validate(TransactionRequest request) {
        if (request == null) {
            return ValidationResult.failure("Request body is required");
        }

        if (request.amount() == null) {
            return ValidationResult.failure("amount is required");
        }
        if (request.amount().compareTo(BigDecimal.ZERO) <= 0) {
            return ValidationResult.failure("amount must be greater than 0");
        }

        if (request.type() == null || request.type().isBlank()) {
            return ValidationResult.failure("type is required");
        }
        if (!VALID_TYPES.contains(request.type())) {
            return ValidationResult.failure("type must be TRANSFER, DEPOSIT, or WITHDRAWAL");
        }

        if (request.currency() == null || request.currency().isBlank()) {
            return ValidationResult.failure("currency is required");
        }
        if (request.currency().length() != 3) {
            return ValidationResult.failure("currency must be a 3-letter ISO 4217 code");
        }

        return switch (request.type()) {
            case "TRANSFER" -> validateTransfer(request);
            case "DEPOSIT" -> validateDeposit(request);
            case "WITHDRAWAL" -> validateWithdrawal(request);
            default -> ValidationResult.failure("type must be TRANSFER, DEPOSIT, or WITHDRAWAL");
        };
    }

    private ValidationResult validateTransfer(TransactionRequest request) {
        if (request.fromAccountId() == null) {
            return ValidationResult.failure("fromAccountId is required for TRANSFER");
        }
        if (request.toAccountId() == null) {
            return ValidationResult.failure("toAccountId is required for TRANSFER");
        }
        return ValidationResult.success();
    }

    private ValidationResult validateDeposit(TransactionRequest request) {
        if (request.toAccountId() == null) {
            return ValidationResult.failure("toAccountId is required for DEPOSIT");
        }
        return ValidationResult.success();
    }

    private ValidationResult validateWithdrawal(TransactionRequest request) {
        if (request.fromAccountId() == null) {
            return ValidationResult.failure("fromAccountId is required for WITHDRAWAL");
        }
        return ValidationResult.success();
    }
}
