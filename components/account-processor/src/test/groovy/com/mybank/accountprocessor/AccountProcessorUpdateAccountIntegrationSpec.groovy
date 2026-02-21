package com.mybank.accountprocessor

import org.awaitility.Awaitility
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.kafka.core.KafkaTemplate
import spock.lang.Specification

import java.util.concurrent.TimeUnit

/**
 * BDD integration spec for UpdateAccount flow.
 * Uses local containers (docker-compose): cd infrastructure && docker-compose up -d
 */
class AccountProcessorUpdateAccountIntegrationSpec extends BaseIntegrationSpec {

    KafkaTemplate<String, String> kafkaTemplate
    JdbcTemplate jdbcTemplate

    def setup() {
        kafkaTemplate = IntegrationTestContextHolder.context.getBean(KafkaTemplate)
        jdbcTemplate = IntegrationTestContextHolder.context.getBean(JdbcTemplate)
    }

    def "updating an account persists status change and outbox row"() {
        given: "an existing account created via CreateAccountCommand"
        def createCommandId = UUID.randomUUID()
        def customerId = UUID.randomUUID()
        def createCommand = """
        {
            "commandId": "${createCommandId}",
            "commandType": "CREATE_ACCOUNT",
            "customerId": "${customerId}",
            "type": "CHECKING",
            "currency": "USD"
        }
        """.stripIndent().trim()
        kafkaTemplate.send("account.commands", createCommand)
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until { jdbcTemplate.queryForList("SELECT * FROM accounts WHERE customer_id = ?", customerId.toString()).size() >= 1 }
        def accounts = jdbcTemplate.queryForList("SELECT id FROM accounts WHERE customer_id = ?", customerId.toString())
        def accountId = accounts[0].id.toString()

        and: "an UpdateAccountCommand with status=FROZEN"
        def updateCommandId = UUID.randomUUID()
        def updateCommand = """
        {
            "commandId": "${updateCommandId}",
            "commandType": "UPDATE_ACCOUNT",
            "accountId": "${accountId}",
            "status": "FROZEN"
        }
        """.stripIndent().trim()

        when: "the update command is produced to account.commands"
        kafkaTemplate.send("account.commands", updateCommand)

        then: "the account status is updated within 10 seconds"
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until {
                    def rows = jdbcTemplate.queryForList("SELECT status FROM accounts WHERE id = ?", UUID.fromString(accountId))
                    rows.size() == 1 && rows[0].status == "FROZEN"
                }

        and: "an outbox row exists for ACCOUNT_UPDATED"
        def outbox = jdbcTemplate.queryForList("SELECT * FROM outbox WHERE payload::text LIKE ?", "%ACCOUNT_UPDATED%")
        outbox.any { it.payload?.toString()?.contains("FROZEN") && it.payload?.toString()?.contains(accountId) }
    }
}
