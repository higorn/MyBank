package com.mybank.accountprocessor;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mybank.accountprocessor.command.CloseAccountCommand;
import com.mybank.accountprocessor.command.CreateAccountCommand;
import com.mybank.accountprocessor.command.UpdateAccountCommand;
import org.springframework.stereotype.Component;

import java.io.IOException;

@Component
public class CommandParser {

    private final ObjectMapper objectMapper;

    public CommandParser(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    public Object parse(String json) throws IOException {
        JsonNode node = objectMapper.readTree(json);
        String commandType = node.has("commandType") ? node.get("commandType").asText() : null;

        return switch (commandType != null ? commandType : "") {
            case "CREATE_ACCOUNT" -> objectMapper.treeToValue(node, CreateAccountCommand.class);
            case "UPDATE_ACCOUNT" -> objectMapper.treeToValue(node, UpdateAccountCommand.class);
            case "CLOSE_ACCOUNT" -> objectMapper.treeToValue(node, CloseAccountCommand.class);
            default -> throw new IllegalArgumentException("Unknown commandType: " + commandType);
        };
    }
}
