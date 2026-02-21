package com.mybank.accountprocessor.command;

public interface AccountCommand {

    String commandId();

    String commandType();
}
