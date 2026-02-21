package com.mybank.accountprocessor

import com.fasterxml.jackson.databind.ObjectMapper
import com.mybank.accountprocessor.command.CreateAccountCommand
import com.mybank.accountprocessor.handler.CreateAccountHandler
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.test.context.ActiveProfiles
import org.springframework.test.context.ContextConfiguration
import spock.lang.Specification

/**
 * Test Case 1: Happy path – when a valid CreateAccountCommand is processed,
 * an account row is inserted with correct data and an outbox row is inserted
 * with the correct payload.
 */
@SpringBootTest(classes = [AccountProcessorApplication], properties = ["spring.profiles.active=createaccount-handler-test"])
@ActiveProfiles("createaccount-handler-test")
@ContextConfiguration
@Import(IntegrationTestContextHolder)
class CreateAccountHandlerSpec extends Specification {

    CreateAccountHandler handler
    JdbcTemplate jdbcTemplate
    ObjectMapper objectMapper

    def setup() {
        handler = IntegrationTestContextHolder.context.getBean(CreateAccountHandler)
        jdbcTemplate = IntegrationTestContextHolder.context.getBean(JdbcTemplate)
        objectMapper = IntegrationTestContextHolder.context.getBean(ObjectMapper)
    }

    def "happy path: processes CreateAccountCommand and inserts account + outbox row"() {
        given: "a valid CreateAccountCommand"
        def command = new CreateAccountCommand(
                "550e8400-e29b-41d4-a716-446655440000",
                "CREATE_ACCOUNT",
                "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
                "CHECKING",
                "USD"
        )

        when: "handler processes the command"
        handler.handle(command)

        then: "one account row exists with correct data"
        def accounts = jdbcTemplate.queryForList("SELECT * FROM accounts")
        accounts.size() == 1
        accounts[0].customer_id.toString() == "6ba7b810-9dad-11d1-80b4-00c04fd430c8"
        accounts[0].type == "CHECKING"
        accounts[0].currency == "USD"
        accounts[0].balance == 0
        accounts[0].status == "ACTIVE"
        accounts[0].account_number != null
        accounts[0].account_number.length() > 0

        and: "one outbox row exists with correct payload structure"
        def outbox = jdbcTemplate.queryForList("SELECT * FROM outbox")
        outbox.size() == 1
        outbox[0].topic == "account.events"
        outbox[0].aggregate_type == "account"
        outbox[0].payload != null
        outbox[0].payload.contains("ACCOUNT_CREATED")
        outbox[0].payload.contains("accountId")
        outbox[0].payload.contains("accountNumber")
        outbox[0].payload.contains("customerId")
        outbox[0].payload.contains("createdAt")
    }

    /**
     * Test Case 4: Outbox payload structure – correct AccountCreatedEvent format per CONTRACTS.md.
     */
    def "outbox payload has correct AccountCreatedEvent structure"() {
        given: "a valid CreateAccountCommand"
        def command = new CreateAccountCommand(
                "550e8400-e29b-41d4-a716-446655440002",
                "CREATE_ACCOUNT",
                "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
                "SAVINGS",
                "EUR"
        )

        when: "handler processes the command"
        handler.handle(command)

        then: "outbox payload is valid JSON with all required AccountCreatedEvent fields"
        def outbox = jdbcTemplate.queryForList("SELECT * FROM outbox ORDER BY created_at DESC")
        def latestOutbox = outbox.find { it.payload.contains("SAVINGS") && it.payload.contains("EUR") }
        latestOutbox != null
        def payload = objectMapper.readTree(latestOutbox.payload as String)
        payload.isObject()

        and: "all required fields are present with correct types"
        payload.has("eventId") && payload.get("eventId").isTextual()
        payload.has("eventType") && payload.get("eventType").asText() == "ACCOUNT_CREATED"
        payload.has("accountId") && payload.get("accountId").isTextual()
        payload.has("accountNumber") && payload.get("accountNumber").isTextual()
        payload.has("customerId") && payload.get("customerId").isTextual()
        payload.has("type") && payload.get("type").isTextual()
        payload.has("currency") && payload.get("currency").isTextual()
        payload.has("createdAt") && payload.get("createdAt").isTextual()

        and: "values match the created account and command"
        def accounts = jdbcTemplate.queryForList("SELECT * FROM accounts ORDER BY created_at DESC")
        def latestAccount = accounts.find { it.type == "SAVINGS" && it.currency == "EUR" }
        latestAccount != null
        payload.get("accountId").asText() == latestAccount.id.toString()
        payload.get("accountNumber").asText() == latestAccount.account_number
        payload.get("customerId").asText() == command.customerId
        payload.get("type").asText() == command.type
        payload.get("currency").asText() == command.currency

        and: "eventId and createdAt are valid UUID and ISO-8601"
        UUID.fromString(payload.get("eventId").asText())
        java.time.Instant.parse(payload.get("createdAt").asText())
    }
}
