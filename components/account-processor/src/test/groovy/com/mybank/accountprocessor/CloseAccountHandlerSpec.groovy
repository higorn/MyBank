package com.mybank.accountprocessor

import com.fasterxml.jackson.databind.ObjectMapper
import com.mybank.accountprocessor.command.CloseAccountCommand
import com.mybank.accountprocessor.command.CreateAccountCommand
import com.mybank.accountprocessor.handler.CloseAccountHandler
import com.mybank.accountprocessor.handler.CreateAccountHandler
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.test.context.ActiveProfiles
import org.springframework.test.context.ContextConfiguration
import org.springframework.test.context.TestPropertySource
import spock.lang.Specification

/**
 * Step 5: CloseAccount Handler – TDD integration test.
 * Given account with balance=0, when CloseAccountCommand, then status=CLOSED, closed_at set, outbox row.
 * Negative test: balance != 0 → throw.
 */
@SpringBootTest(classes = [AccountProcessorApplication], properties = ["spring.profiles.active=closeaccount-handler-test"])
@ActiveProfiles("closeaccount-handler-test")
@TestPropertySource(properties = ["spring.datasource.url=jdbc:h2:mem:banking-close;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1;INIT=CREATE DOMAIN IF NOT EXISTS jsonb AS text"])
@ContextConfiguration
@Import(IntegrationTestContextHolder)
class CloseAccountHandlerSpec extends Specification {

    CreateAccountHandler createAccountHandler
    CloseAccountHandler closeAccountHandler
    JdbcTemplate jdbcTemplate
    ObjectMapper objectMapper

    def setup() {
        createAccountHandler = IntegrationTestContextHolder.context.getBean(CreateAccountHandler)
        closeAccountHandler = IntegrationTestContextHolder.context.getBean(CloseAccountHandler)
        jdbcTemplate = IntegrationTestContextHolder.context.getBean(JdbcTemplate)
        objectMapper = IntegrationTestContextHolder.context.getBean(ObjectMapper)
    }

    def "given account with balance=0, when CloseAccountCommand, then status=CLOSED, closed_at set, outbox row for AccountClosedEvent"() {
        given: "an existing account with balance=0"
        createAccountHandler.handle(new CreateAccountCommand(
                "550e8400-e29b-41d4-a716-446655440000",
                "CREATE_ACCOUNT",
                "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
                "CHECKING",
                "USD"
        ))
        def accounts = jdbcTemplate.queryForList("SELECT * FROM accounts")
        def accountId = accounts[0].id.toString()

        and: "a CloseAccountCommand"
        def command = new CloseAccountCommand(
                "550e8400-e29b-41d4-a716-446655440001",
                "CLOSE_ACCOUNT",
                accountId
        )

        when: "handler processes the command"
        closeAccountHandler.handle(command)

        then: "account status is CLOSED and closed_at is set"
        def closedAccounts = jdbcTemplate.queryForList("SELECT * FROM accounts WHERE id = ?", UUID.fromString(accountId))
        closedAccounts.size() == 1
        closedAccounts[0].status == "CLOSED"
        closedAccounts[0].closed_at != null

        and: "outbox row exists with AccountClosedEvent payload"
        def outbox = jdbcTemplate.queryForList("SELECT * FROM outbox WHERE payload LIKE '%ACCOUNT_CLOSED%'")
        outbox.size() == 1
        def payload = objectMapper.readTree(outbox[0].payload as String)
        payload.get("eventType").asText() == "ACCOUNT_CLOSED"
        payload.get("accountId").asText() == accountId
        payload.has("eventId") && payload.has("closedAt")
    }

    def "when balance != 0, throws exception"() {
        given: "an existing account with non-zero balance"
        createAccountHandler.handle(new CreateAccountCommand(
                "550e8400-e29b-41d4-a716-446655440002",
                "CREATE_ACCOUNT",
                "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
                "CHECKING",
                "USD"
        ))
        def accounts = jdbcTemplate.queryForList("SELECT * FROM accounts ORDER BY created_at DESC")
        def accountId = accounts[0].id.toString()
        jdbcTemplate.update("UPDATE accounts SET balance = 100.00 WHERE id = ?", UUID.fromString(accountId))

        and: "a CloseAccountCommand"
        def command = new CloseAccountCommand(
                "550e8400-e29b-41d4-a716-446655440003",
                "CLOSE_ACCOUNT",
                accountId
        )

        when: "handler processes the command"
        closeAccountHandler.handle(command)

        then: "exception is thrown"
        thrown(IllegalArgumentException)
    }

    def "when account does not exist, throws exception"() {
        given: "CloseAccountCommand for non-existent account"
        def command = new CloseAccountCommand(
                "550e8400-e29b-41d4-a716-446655440004",
                "CLOSE_ACCOUNT",
                "00000000-0000-0000-0000-000000000000"
        )

        when: "handler processes the command"
        closeAccountHandler.handle(command)

        then: "exception is thrown"
        thrown(IllegalArgumentException)
    }

    def "when account is already closed, throws exception"() {
        given: "an existing account"
        createAccountHandler.handle(new CreateAccountCommand(
                "550e8400-e29b-41d4-a716-446655440005",
                "CREATE_ACCOUNT",
                "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
                "CHECKING",
                "USD"
        ))
        def accounts = jdbcTemplate.queryForList("SELECT * FROM accounts ORDER BY created_at DESC")
        def accountId = accounts[0].id.toString()

        and: "account is already closed"
        jdbcTemplate.update("UPDATE accounts SET status = 'CLOSED', closed_at = ? WHERE id = ?", java.time.Instant.now(), UUID.fromString(accountId))

        and: "a CloseAccountCommand"
        def command = new CloseAccountCommand(
                "550e8400-e29b-41d4-a716-446655440006",
                "CLOSE_ACCOUNT",
                accountId
        )

        when: "handler processes the command"
        closeAccountHandler.handle(command)

        then: "exception is thrown"
        thrown(IllegalArgumentException)
    }

    def "when account has pending transactions, throws exception"() {
        given: "an existing account with balance=0"
        createAccountHandler.handle(new CreateAccountCommand(
                "550e8400-e29b-41d4-a716-446655440007",
                "CREATE_ACCOUNT",
                "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
                "CHECKING",
                "USD"
        ))
        def accounts = jdbcTemplate.queryForList("SELECT * FROM accounts ORDER BY created_at DESC")
        def accountId = accounts[0].id.toString()

        and: "a pending transaction (status PENDING, completed_at null)"
        jdbcTemplate.update("""
            INSERT INTO transactions (id, from_account_id, to_account_id, amount, type, currency, status, idempotency_key, created_at)
            VALUES (?, ?, ?, 50.00, 'TRANSFER', 'USD', 'PENDING', ?, ?)
            """, UUID.randomUUID(), UUID.fromString(accountId), UUID.randomUUID(), "pending-tx-" + UUID.randomUUID(), java.time.Instant.now())

        and: "a CloseAccountCommand"
        def command = new CloseAccountCommand(
                "550e8400-e29b-41d4-a716-446655440008",
                "CLOSE_ACCOUNT",
                accountId
        )

        when: "handler processes the command"
        closeAccountHandler.handle(command)

        then: "exception is thrown"
        thrown(IllegalArgumentException)
    }
}
