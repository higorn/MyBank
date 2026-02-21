package com.mybank.accountprocessor

import com.fasterxml.jackson.databind.ObjectMapper
import com.mybank.accountprocessor.command.CreateAccountCommand
import com.mybank.accountprocessor.command.UpdateAccountCommand
import com.mybank.accountprocessor.handler.CreateAccountHandler
import com.mybank.accountprocessor.handler.UpdateAccountHandler
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.test.context.ActiveProfiles
import org.springframework.test.context.ContextConfiguration
import org.springframework.test.context.TestPropertySource
import spock.lang.Specification

/**
 * Step 4: UpdateAccount Handler – TDD integration test.
 * Given existing account, when UpdateAccountCommand (e.g. status=FROZEN),
 * then account updated and outbox row for AccountUpdatedEvent.
 */
@SpringBootTest(classes = [AccountProcessorApplication], properties = ["spring.profiles.active=updateaccount-handler-test"])
@ActiveProfiles("updateaccount-handler-test")
@TestPropertySource(properties = ["spring.datasource.url=jdbc:h2:mem:banking-update;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1;INIT=CREATE DOMAIN IF NOT EXISTS jsonb AS text"])
@ContextConfiguration
@Import(IntegrationTestContextHolder)
class UpdateAccountHandlerSpec extends Specification {

    CreateAccountHandler createAccountHandler
    UpdateAccountHandler updateAccountHandler
    JdbcTemplate jdbcTemplate
    ObjectMapper objectMapper

    def setup() {
        createAccountHandler = IntegrationTestContextHolder.context.getBean(CreateAccountHandler)
        updateAccountHandler = IntegrationTestContextHolder.context.getBean(UpdateAccountHandler)
        jdbcTemplate = IntegrationTestContextHolder.context.getBean(JdbcTemplate)
        objectMapper = IntegrationTestContextHolder.context.getBean(ObjectMapper)
    }

    def "given existing account, when UpdateAccountCommand status=FROZEN, then account updated and outbox row for AccountUpdatedEvent"() {
        given: "an existing account"
        createAccountHandler.handle(new CreateAccountCommand(
                "550e8400-e29b-41d4-a716-446655440000",
                "CREATE_ACCOUNT",
                "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
                "CHECKING",
                "USD"
        ))
        def accounts = jdbcTemplate.queryForList("SELECT * FROM accounts")
        def accountId = accounts[0].id.toString()

        and: "an UpdateAccountCommand to freeze the account"
        def command = new UpdateAccountCommand(
                "550e8400-e29b-41d4-a716-446655440001",
                "UPDATE_ACCOUNT",
                accountId,
                "FROZEN"
        )

        when: "handler processes the command"
        updateAccountHandler.handle(command)

        then: "account status is updated"
        def updatedAccounts = jdbcTemplate.queryForList("SELECT * FROM accounts WHERE id = ?", UUID.fromString(accountId))
        updatedAccounts.size() == 1
        updatedAccounts[0].status == "FROZEN"
        updatedAccounts[0].updated_at != null

        and: "outbox row exists with AccountUpdatedEvent payload"
        def outbox = jdbcTemplate.queryForList("SELECT * FROM outbox WHERE payload LIKE '%ACCOUNT_UPDATED%'")
        outbox.size() == 1
        def payload = objectMapper.readTree(outbox[0].payload as String)
        payload.get("eventType").asText() == "ACCOUNT_UPDATED"
        payload.get("accountId").asText() == accountId
        payload.get("status").asText() == "FROZEN"
        payload.has("eventId") && payload.has("updatedAt")
    }

    def "when account does not exist, throws exception"() {
        given: "UpdateAccountCommand for non-existent account"
        def command = new UpdateAccountCommand(
                "550e8400-e29b-41d4-a716-446655440002",
                "UPDATE_ACCOUNT",
                "00000000-0000-0000-0000-000000000000",
                "FROZEN"
        )

        when: "handler processes the command"
        updateAccountHandler.handle(command)

        then: "exception is thrown"
        thrown(IllegalArgumentException)
    }

    def "when account is closed, throws exception"() {
        given: "an existing account"
        createAccountHandler.handle(new CreateAccountCommand(
                "550e8400-e29b-41d4-a716-446655440003",
                "CREATE_ACCOUNT",
                "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
                "CHECKING",
                "USD"
        ))
        def accounts = jdbcTemplate.queryForList("SELECT * FROM accounts ORDER BY created_at DESC")
        def accountId = accounts[0].id.toString()

        and: "account is closed"
        jdbcTemplate.update("UPDATE accounts SET status = 'CLOSED', closed_at = ? WHERE id = ?", java.time.Instant.now(), UUID.fromString(accountId))

        and: "UpdateAccountCommand to update the closed account"
        def command = new UpdateAccountCommand(
                "550e8400-e29b-41d4-a716-446655440004",
                "UPDATE_ACCOUNT",
                accountId,
                "FROZEN"
        )

        when: "handler processes the command"
        updateAccountHandler.handle(command)

        then: "exception is thrown"
        thrown(IllegalArgumentException)
    }
}
