package com.mybank.accountapi.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import java.util.UUID;

public record CreateAccountRequest(
        @NotNull(message = "customerId is required")
        UUID customerId,
        @NotBlank(message = "type is required")
        @Pattern(regexp = "CHECKING|SAVINGS", message = "type must be CHECKING or SAVINGS")
        String type,
        @NotBlank(message = "currency is required")
        @Size(min = 3, max = 3, message = "currency must be a 3-letter ISO 4217 code")
        String currency
) {
}
