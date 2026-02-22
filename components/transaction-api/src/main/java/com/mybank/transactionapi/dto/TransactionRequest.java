package com.mybank.transactionapi.dto;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.math.BigDecimal;
import java.util.UUID;

/**
 * Request body for POST /transactions.
 * Matches CONTRACTS.md Transaction API spec.
 */
public record TransactionRequest(
        @JsonProperty("fromAccountId") UUID fromAccountId,
        @JsonProperty("toAccountId") UUID toAccountId,
        @JsonProperty("amount") BigDecimal amount,
        @JsonProperty("type") String type,
        @JsonProperty("currency") String currency
) {
}
