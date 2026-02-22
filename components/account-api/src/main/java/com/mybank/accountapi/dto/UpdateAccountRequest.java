package com.mybank.accountapi.dto;

import jakarta.validation.constraints.Pattern;

public record UpdateAccountRequest(
        @Pattern(regexp = "ACTIVE|FROZEN", message = "status must be ACTIVE or FROZEN")
        String status
) {
}
