package com.mybank.accountprocessor

import com.mybank.accountprocessor.command.CloseAccountCommand
import com.mybank.accountprocessor.command.CreateAccountCommand
import com.mybank.accountprocessor.command.UpdateAccountCommand
import com.mybank.accountprocessor.handler.CloseAccountHandler
import com.mybank.accountprocessor.handler.CreateAccountHandler
import com.mybank.accountprocessor.handler.UpdateAccountHandler
import spock.lang.Specification

/**
 * Step 6: Command Router Bean – unit test.
 * Given JSON with commandType, when route, then correct handler is invoked.
 */
class AccountCommandRouterSpec extends Specification {

    CommandParser commandParser = new CommandParser(new com.fasterxml.jackson.databind.ObjectMapper())
    CreateAccountHandler createAccountHandler = Mock()
    UpdateAccountHandler updateAccountHandler = Mock()
    CloseAccountHandler closeAccountHandler = Mock()
    AccountCommandRouter router = new AccountCommandRouter(commandParser, createAccountHandler, updateAccountHandler, closeAccountHandler)

    def "given CREATE_ACCOUNT JSON, when route, then CreateAccountHandler invoked"() {
        given: "valid CreateAccountCommand JSON"
        def json = """
        {
            "commandId": "550e8400-e29b-41d4-a716-446655440000",
            "commandType": "CREATE_ACCOUNT",
            "customerId": "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
            "type": "CHECKING",
            "currency": "USD"
        }
        """.stripIndent().trim()

        when: "route is called"
        router.route(json)

        then: "CreateAccountHandler is invoked with CreateAccountCommand"
        1 * createAccountHandler.handle(_ as CreateAccountCommand)
        0 * updateAccountHandler.handle(_)
        0 * closeAccountHandler.handle(_)
    }

    def "given UPDATE_ACCOUNT JSON, when route, then UpdateAccountHandler invoked"() {
        given: "valid UpdateAccountCommand JSON"
        def json = """
        {
            "commandId": "550e8400-e29b-41d4-a716-446655440001",
            "commandType": "UPDATE_ACCOUNT",
            "accountId": "6ba7b810-9dad-11d1-80b4-00c04fd430c9",
            "status": "FROZEN"
        }
        """.stripIndent().trim()

        when: "route is called"
        router.route(json)

        then: "UpdateAccountHandler is invoked with UpdateAccountCommand"
        0 * createAccountHandler.handle(_)
        1 * updateAccountHandler.handle(_ as UpdateAccountCommand)
        0 * closeAccountHandler.handle(_)
    }

    def "given CLOSE_ACCOUNT JSON, when route, then CloseAccountHandler invoked"() {
        given: "valid CloseAccountCommand JSON"
        def json = """
        {
            "commandId": "550e8400-e29b-41d4-a716-446655440002",
            "commandType": "CLOSE_ACCOUNT",
            "accountId": "6ba7b810-9dad-11d1-80b4-00c04fd430c9"
        }
        """.stripIndent().trim()

        when: "route is called"
        router.route(json)

        then: "CloseAccountHandler is invoked with CloseAccountCommand"
        0 * createAccountHandler.handle(_)
        0 * updateAccountHandler.handle(_)
        1 * closeAccountHandler.handle(_ as CloseAccountCommand)
    }

    def "given unknown commandType, when route, then throws IllegalArgumentException"() {
        given: "JSON with unknown commandType"
        def json = """
        {
            "commandId": "550e8400-e29b-41d4-a716-446655440099",
            "commandType": "UNKNOWN_COMMAND"
        }
        """.stripIndent().trim()

        when: "route is called"
        router.route(json)

        then: "IllegalArgumentException is thrown"
        thrown(IllegalArgumentException)
        0 * createAccountHandler.handle(_)
        0 * updateAccountHandler.handle(_)
        0 * closeAccountHandler.handle(_)
    }

    def "given invalid JSON, when route, then throws IOException"() {
        given: "invalid JSON"
        def json = "{ invalid json }"

        when: "route is called"
        router.route(json)

        then: "IOException is thrown"
        thrown(IOException)
        0 * createAccountHandler.handle(_)
        0 * updateAccountHandler.handle(_)
        0 * closeAccountHandler.handle(_)
    }
}
