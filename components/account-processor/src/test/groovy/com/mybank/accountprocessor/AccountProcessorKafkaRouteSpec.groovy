package com.mybank.accountprocessor

import org.apache.camel.ProducerTemplate
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.test.context.ActiveProfiles
import org.springframework.test.context.ContextConfiguration
import spock.lang.Specification

/**
 * Step 7: Camel Route with Kafka Consumer – integration test.
 * Uses direct: endpoint to simulate Kafka message flow (avoids EmbeddedKafka/Camel-Kafka integration issues).
 * Sends CreateAccountCommand JSON through the route, asserts row in accounts and outbox.
 * The production route consumes from kafka:account.commands; this test verifies the handler chain.
 */
@SpringBootTest(classes = [AccountProcessorApplication, TestRouteConfiguration], properties = ["spring.profiles.active=kafka-route-test"])
@ActiveProfiles("kafka-route-test")
@ContextConfiguration
@Import(IntegrationTestContextHolder)
class AccountProcessorKafkaRouteSpec extends Specification {

    ProducerTemplate producerTemplate
    JdbcTemplate jdbcTemplate

    def setup() {
        producerTemplate = IntegrationTestContextHolder.context.getBean(ProducerTemplate)
        jdbcTemplate = IntegrationTestContextHolder.context.getBean(JdbcTemplate)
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
        outbox.any { it.payload?.contains("ACCOUNT_CREATED") }
    }
}
