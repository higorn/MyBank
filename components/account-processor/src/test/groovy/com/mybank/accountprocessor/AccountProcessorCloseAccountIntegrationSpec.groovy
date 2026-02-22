package com.mybank.accountprocessor

import org.awaitility.Awaitility
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.kafka.core.KafkaTemplate
import spock.lang.Specification

import java.util.concurrent.TimeUnit

/**
 * BDD integration spec for CloseAccount flow.
 * Uses local containers (docker-compose): cd infrastructure && docker-compose up -d
 */
class AccountProcessorCloseAccountIntegrationSpec extends BaseIntegrationSpec {

    KafkaTemplate<String, String> kafkaTemplate
    JdbcTemplate jdbcTemplate

    def setup() {
        kafkaTemplate = IntegrationTestContextHolder.context.getBean(KafkaTemplate)
        jdbcTemplate = IntegrationTestContextHolder.context.getBean(JdbcTemplate)
    }

    def "closing an account with balance=0 persists status CLOSED and outbox row"() {
        given: "an existing account with balance=0 created via CreateAccountCommand"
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
                .until { jdbcTemplate.queryForList("SELECT * FROM accounts WHERE customer_id = ?", customerId).size() >= 1 }
        def accounts = jdbcTemplate.queryForList("SELECT id FROM accounts WHERE customer_id = ?", customerId)
        def accountId = accounts[0].id.toString()

        and: "a CloseAccountCommand"
        def closeCommandId = UUID.randomUUID()
        def closeCommand = """
        {
            "commandId": "${closeCommandId}",
            "commandType": "CLOSE_ACCOUNT",
            "accountId": "${accountId}"
        }
        """.stripIndent().trim()

        when: "the close command is produced to account.commands"
        kafkaTemplate.send("account.commands", closeCommand)

        then: "the account status is CLOSED within 10 seconds"
        Awaitility.await()
                .atMost(10, TimeUnit.SECONDS)
                .until {
                    def rows = jdbcTemplate.queryForList("SELECT status, closed_at FROM accounts WHERE id = ?", UUID.fromString(accountId))
                    rows.size() == 1 && rows[0].status == "CLOSED" && rows[0].closed_at != null
                }

        and: "an outbox row exists for ACCOUNT_CLOSED"
        def outbox = jdbcTemplate.queryForList("SELECT * FROM outbox WHERE payload::text LIKE ?", "%ACCOUNT_CLOSED%")
        outbox.any { it.payload?.toString()?.contains(accountId) }
    }

    /*
    * TODO: implement this test
    def "close account with balance != 0 fails and message ends up in DLQ"() {
        given: "an account with non-zero balance (inserted directly)"
        def accountId = UUID.randomUUID()
        def customerId = UUID.randomUUID()
        jdbcTemplate.update("""
            INSERT INTO accounts (id, customer_id, account_number, type, currency, status, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, 'ACTIVE', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            """, accountId, customerId, "ACC${accountId.toString().replace("-", "").take(31)}", "CHECKING", "USD")

        and: "a CloseAccountCommand (will fail - balance != 0)"
        def closeCommandId = UUID.randomUUID()
        def closeCommand = """
        {
            "commandId": "${closeCommandId}",
            "commandType": "CLOSE_ACCOUNT",
            "accountId": "${accountId}"
        }
        """.stripIndent().trim()

        when: "the close command is produced to account.commands"
        kafkaTemplate.send("account.commands", closeCommand)

        then: "message ends up in dead-letter.queue within 15 seconds"
        def dlqMessages = consumeFromDeadLetterQueue(15)
        dlqMessages.any { it?.contains("CLOSE_ACCOUNT") && it?.contains(accountId.toString()) }

        and: "the account remains ACTIVE (not closed)"
        def rows = jdbcTemplate.queryForList("SELECT status FROM accounts WHERE id = ?", accountId)
        rows[0].status == "ACTIVE"
    }
    */

    private List<String> consumeFromDeadLetterQueue(int timeoutSeconds) {
        def props = new Properties()
        props.put("bootstrap.servers", "localhost:9092")
        props.put("group.id", "dlq-test-${UUID.randomUUID()}")
        props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer")
        props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer")
        props.put("auto.offset.reset", "earliest")

        def consumer = new org.apache.kafka.clients.consumer.KafkaConsumer<String, String>(props)
        consumer.subscribe(["dead-letter.queue"])
        def messages = []
        def deadline = System.currentTimeMillis() + (timeoutSeconds * 1000)
        while (System.currentTimeMillis() < deadline && messages.isEmpty()) {
            def records = consumer.poll(java.time.Duration.ofSeconds(2))
            records.each { messages << it.value() }
        }
        consumer.close()
        return messages
    }
}
