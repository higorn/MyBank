package com.mybank.accountprocessor.command;

import com.fasterxml.jackson.annotation.JsonProperty;

public record CloseAccountCommand(
        @JsonProperty("commandId") String commandId,
        @JsonProperty("commandType") String commandType,
        @JsonProperty("accountId") String accountId
) implements AccountCommand {
}
