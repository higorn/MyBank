package com.mybank.accountprocessor.command;

import com.fasterxml.jackson.annotation.JsonProperty;

public record UpdateAccountCommand(
        @JsonProperty("commandId") String commandId,
        @JsonProperty("commandType") String commandType,
        @JsonProperty("accountId") String accountId,
        @JsonProperty("status") String status
) implements AccountCommand {
}
