package com.mybank.accountprocessor

import org.awaitility.Awaitility
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.kafka.core.KafkaTemplate
import spock.lang.Specification

import java.util.concurrent.TimeUnit

/**
 * BDD integration spec for CreateAccount flow.
 * Uses local containers (docker-compose): cd infrastructure && docker-compose up -d
 */
class AccountProcessorCreateAccountIntegrationSpec extends BaseIntegrationSpec {

    KafkaTemplate<String, String> kafkaTemplate
    JdbcTemplate jdbcTemplate

    def setup() {
        kafkaTemplate = IntegrationTestContextHolder.context.getBean(KafkaTemplate)
        jdbcTemplate = IntegrationTestContextHolder.context.getBean(JdbcTemplate)
    }

    def "creating an account persists to database and outbox"() {
        given: "a valid CreateAccountCommand"
        def commandId = UUID.randomUUID()
        def customerId = UUID.randomUUID()
        def command = """
        {
            "commandId": "${commandId}",
            "commandType": "CREATE_ACCOUNT",
            "customerId": "${customerId}",
            "type": "CHECKING",
            "currency": "USD"
        }
        """.stripIndent().trim()

        when: "the command is produced to account.commands"
        kafkaTemplate.send("account.commands", command)

        then: "an account row exists within 10 seconds"
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until { jdbcTemplate.queryForList("SELECT * FROM accounts WHERE customer_id = ?", customerId).size() >= 1 }

        and: "an outbox row exists for account.events"
        def outbox = jdbcTemplate.queryForList("SELECT * FROM outbox WHERE payload::text LIKE ?", "%${customerId}%")
        outbox.size() >= 1
        outbox.any { it.payload?.toString()?.contains("ACCOUNT_CREATED") }
    }

    def "duplicate commandId is ignored (idempotency)"() {
        given: "a valid CreateAccountCommand"
        def commandId = UUID.randomUUID()
        def customerId = "7ba7b810-9dad-11d1-80b4-00c04fd430c9"
        def command = """
        {
            "commandId": "${commandId}",
            "commandType": "CREATE_ACCOUNT",
            "customerId": "${customerId}",
            "type": "SAVINGS",
            "currency": "EUR"
        }
        """.stripIndent().trim()

        when: "the same command is produced twice to account.commands"
        def customerUuid = UUID.fromString(customerId)
        kafkaTemplate.send("account.commands", command)
        Awaitility.await().atMost(10, TimeUnit.SECONDS)
                .until { jdbcTemplate.queryForList("SELECT * FROM accounts WHERE customer_id = ?", customerUuid).size() >= 1 }
        kafkaTemplate.send("account.commands", command)

        then: "only one account row exists"
        jdbcTemplate.queryForList("SELECT * FROM accounts WHERE customer_id = ?", customerUuid).size() == 1

        and: "only one outbox row for this account"
        def accounts = jdbcTemplate.queryForList("SELECT id FROM accounts WHERE customer_id = ?", customerUuid)
        def accountId = accounts[0].id.toString()
        def outbox = jdbcTemplate.queryForList("SELECT * FROM outbox WHERE payload::text LIKE ?", "%${accountId}%")
        outbox.size() == 1
    }
}
