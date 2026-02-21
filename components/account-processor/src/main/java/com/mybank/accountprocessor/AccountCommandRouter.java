package com.mybank.accountprocessor;

import com.mybank.accountprocessor.command.AccountCommand;
import com.mybank.accountprocessor.command.CloseAccountCommand;
import com.mybank.accountprocessor.command.CreateAccountCommand;
import com.mybank.accountprocessor.command.UpdateAccountCommand;
import com.mybank.accountprocessor.handler.CloseAccountHandler;
import com.mybank.accountprocessor.handler.CreateAccountHandler;
import com.mybank.accountprocessor.handler.UpdateAccountHandler;
import org.springframework.stereotype.Component;

import java.io.IOException;

@Component
public class AccountCommandRouter {

    private final CommandParser commandParser;
    private final CreateAccountHandler createAccountHandler;
    private final UpdateAccountHandler updateAccountHandler;
    private final CloseAccountHandler closeAccountHandler;

    public AccountCommandRouter(CommandParser commandParser,
                               CreateAccountHandler createAccountHandler,
                               UpdateAccountHandler updateAccountHandler,
                               CloseAccountHandler closeAccountHandler) {
        this.commandParser = commandParser;
        this.createAccountHandler = createAccountHandler;
        this.updateAccountHandler = updateAccountHandler;
        this.closeAccountHandler = closeAccountHandler;
    }

    public void route(String json) throws IOException {
        AccountCommand command = (AccountCommand) commandParser.parse(json);

        switch (command.commandType()) {
            case "CREATE_ACCOUNT" -> createAccountHandler.handle((CreateAccountCommand) command);
            case "UPDATE_ACCOUNT" -> updateAccountHandler.handle((UpdateAccountCommand) command);
            case "CLOSE_ACCOUNT" -> closeAccountHandler.handle((CloseAccountCommand) command);
            default -> throw new IllegalArgumentException("Unknown commandType: " + command.commandType());
        }
    }
}
