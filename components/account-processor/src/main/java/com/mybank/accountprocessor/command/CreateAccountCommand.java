package com.mybank.accountprocessor.command;

import com.fasterxml.jackson.annotation.JsonProperty;

public record CreateAccountCommand(
        @JsonProperty("commandId") String commandId,
        @JsonProperty("commandType") String commandType,
        @JsonProperty("customerId") String customerId,
        @JsonProperty("type") String type,
        @JsonProperty("currency") String currency
) implements AccountCommand {
}
