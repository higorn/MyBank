package com.mybank.accountprocessor

import com.fasterxml.jackson.databind.ObjectMapper
import spock.lang.Specification
import com.mybank.accountprocessor.command.CreateAccountCommand
import com.mybank.accountprocessor.command.UpdateAccountCommand
import com.mybank.accountprocessor.command.CloseAccountCommand
import java.io.IOException
import com.mybank.accountprocessor.CommandParser

/**
 * Unit tests for CommandParser - JSON parsing to command DTOs.
 */
class CommandParserSpec extends Specification {

    CommandParser parser = new CommandParser(new ObjectMapper())

    def "parses CreateAccountCommand JSON correctly"() {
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

        when: "parse is called"
        def result = parser.parse(json)

        then: "result is CreateAccountCommand with correct fields"
        result instanceof CreateAccountCommand
        result.commandId == "550e8400-e29b-41d4-a716-446655440000"
        result.commandType == "CREATE_ACCOUNT"
        result.customerId == "6ba7b810-9dad-11d1-80b4-00c04fd430c8"
        result.type == "CHECKING"
        result.currency == "USD"
    }

    def "parses UpdateAccountCommand JSON correctly"() {
        given: "valid UpdateAccountCommand JSON"
        def json = """
        {
            "commandId": "550e8400-e29b-41d4-a716-446655440001",
            "commandType": "UPDATE_ACCOUNT",
            "accountId": "6ba7b810-9dad-11d1-80b4-00c04fd430c9",
            "status": "FROZEN"
        }
        """.stripIndent().trim()

        when: "parse is called"
        def result = parser.parse(json)

        then: "result is UpdateAccountCommand with correct fields"
        result instanceof UpdateAccountCommand
        result.commandId == "550e8400-e29b-41d4-a716-446655440001"
        result.commandType == "UPDATE_ACCOUNT"
        result.accountId == "6ba7b810-9dad-11d1-80b4-00c04fd430c9"
        result.status == "FROZEN"
    }

    def "parses CloseAccountCommand JSON correctly"() {
        given: "valid CloseAccountCommand JSON"
        def json = """
        {
            "commandId": "550e8400-e29b-41d4-a716-446655440002",
            "commandType": "CLOSE_ACCOUNT",
            "accountId": "6ba7b810-9dad-11d1-80b4-00c04fd430c9"
        }
        """.stripIndent().trim()

        when: "parse is called"
        def result = parser.parse(json)

        then: "result is CloseAccountCommand with correct fields"
        result instanceof CloseAccountCommand
        result.commandId == "550e8400-e29b-41d4-a716-446655440002"
        result.commandType == "CLOSE_ACCOUNT"
        result.accountId == "6ba7b810-9dad-11d1-80b4-00c04fd430c9"
    }

    def "throws for unknown commandType"() {
        given: "JSON with unknown commandType"
        def json = """
        {
            "commandId": "550e8400-e29b-41d4-a716-446655440099",
            "commandType": "UNKNOWN_COMMAND"
        }
        """.stripIndent().trim()

        when: "parse is called"
        parser.parse(json)

        then: "IllegalArgumentException is thrown"
        thrown(IllegalArgumentException)
    }

    def "throws for invalid JSON"() {
        given: "invalid JSON"
        def json = "{ invalid json }"

        when: "parse is called"
        parser.parse(json)

        then: "IOException is thrown"
        thrown(IOException)
    }
}
