package com.mybank.accountapi.dto;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.util.UUID;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record CreateAccountResponse(
        UUID commandId,
        UUID accountId
) {
}
