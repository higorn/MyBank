package com.mybank.accountprocessor

import org.apache.camel.CamelContext
import org.apache.camel.ProducerTemplate
import org.apache.camel.component.mock.MockEndpoint
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.test.context.ActiveProfiles
import org.springframework.test.context.ContextConfiguration
import spock.lang.Specification

/**
 * Uses direct: endpoint to simulate Kafka message flow (avoids EmbeddedKafka/Camel-Kafka integration issues).
 * Uses in-memory idempotency (no Docker/Redis required).
 */
@SpringBootTest(classes = [AccountProcessorApplication, TestRouteConfiguration], properties = ["spring.profiles.active=kafka-route-test"])
@ActiveProfiles("kafka-route-test")
@ContextConfiguration
@Import(IntegrationTestContextHolder)
class AccountProcessorKafkaRouteSpec extends Specification {

    ProducerTemplate producerTemplate
    JdbcTemplate jdbcTemplate
    CamelContext camelContext

    def setup() {
        producerTemplate = IntegrationTestContextHolder.context.getBean(ProducerTemplate)
        jdbcTemplate = IntegrationTestContextHolder.context.getBean(JdbcTemplate)
        camelContext = IntegrationTestContextHolder.context.getBean(CamelContext)
    }

    def "sending CreateAccountCommand through route results in account and outbox row"() {
        given: "a valid CreateAccountCommand JSON"
        def command = """
        {
            "commandId": "550e8400-e29b-41d4-a716-446655440000",
            "commandType": "CREATE_ACCOUNT",
            "customerId": "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
            "type": "CHECKING",
            "currency": "USD"
        }
        """.stripIndent().trim()

        when: "command is sent through the route (simulating Kafka consumer)"
        producerTemplate.sendBody("direct:testAccountCommand", command)

        then: "account row exists"
        def accounts = jdbcTemplate.queryForList("SELECT * FROM accounts")
        accounts.size() >= 1
        accounts[0].customer_id.toString() == "6ba7b810-9dad-11d1-80b4-00c04fd430c8"
        accounts[0].type == "CHECKING"
        accounts[0].currency == "USD"
        accounts[0].status == "ACTIVE"

        and: "outbox row exists with ACCOUNT_CREATED"
        def outbox = jdbcTemplate.queryForList("SELECT * FROM outbox")
        outbox.size() >= 1
        outbox.any { it.payload?.toString()?.contains("ACCOUNT_CREATED") }
    }

    def "duplicate CreateAccountCommand with same commandId is skipped (idempotency)"() {
        given: "a valid CreateAccountCommand JSON"
        def command = """
        {
            "commandId": "660e8400-e29b-41d4-a716-446655440001",
            "commandType": "CREATE_ACCOUNT",
            "customerId": "7ba7b810-9dad-11d1-80b4-00c04fd430c9",
            "type": "SAVINGS",
            "currency": "EUR"
        }
        """.stripIndent().trim()

        when: "same command is sent twice through the route"
        producerTemplate.sendBody("direct:testAccountCommand", command)
        producerTemplate.sendBody("direct:testAccountCommand", command)

        then: "only one account row exists"
        def accounts = jdbcTemplate.queryForList("SELECT * FROM accounts WHERE customer_id = ?", "7ba7b810-9dad-11d1-80b4-00c04fd430c9")
        accounts.size() == 1
        accounts[0].type == "SAVINGS"
        accounts[0].currency == "EUR"

        and: "only one outbox row for this command"
        def outbox = jdbcTemplate.queryForList("SELECT * FROM outbox WHERE payload::text LIKE ?", "%7ba7b810-9dad-11d1-80b4-00c04fd430c9%")
        outbox.size() == 1
    }

    /*
    * TODO: implement this test
    def "invalid JSON or failing command ends up in dead-letter queue after retries"() {
        given: "a CloseAccountCommand for an account with non-zero balance (will fail)"
        def accountId = java.util.UUID.randomUUID()
        jdbcTemplate.update("""
            INSERT INTO accounts (id, customer_id, account_number, type, currency, balance, status, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, 100, 'ACTIVE', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            """, accountId, "8ba7b810-9dad-11d1-80b4-00c04fd430c0", "ACC${accountId.toString().replace("-", "").take(31)}", "CHECKING", "USD")
        def command = """
        {
            "commandId": "770e8400-e29b-41d4-a716-446655440002",
            "commandType": "CLOSE_ACCOUNT",
            "accountId": "${accountId}"
        }
        """.stripIndent().trim()

        and: "mock endpoint expects the failed message"
        def mockDlq = camelContext.getEndpoint("mock:deadLetterQueue", MockEndpoint)
        mockDlq.expectedMinimumMessageCount(1)

        when: "command is sent through the route (will fail - balance != 0)"
        try {
            producerTemplate.sendBody("direct:testAccountCommand", command)
        } catch (Exception ignored) {
            // Expected: route fails and sends to DLQ, ProducerTemplate rethrows
        }

        then: "message ends up in dead-letter queue after retries"
        mockDlq.assertIsSatisfied(5000)
        mockDlq.receivedExchanges.any { it.in.body?.contains("CLOSE_ACCOUNT") }
    }
    */
}
