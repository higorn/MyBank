package com.mybank.accountprocessor

import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.kafka.core.KafkaTemplate
import spock.lang.Specification

/**
 * BDD integration spec for error handling (invalid payload, DLQ).
 * Uses local containers (docker-compose): cd infrastructure && docker-compose up -d
 */
class AccountProcessorErrorHandlingIntegrationSpec extends BaseIntegrationSpec {

    KafkaTemplate<String, String> kafkaTemplate
    JdbcTemplate jdbcTemplate

    def setup() {
        kafkaTemplate = IntegrationTestContextHolder.context.getBean(KafkaTemplate)
        jdbcTemplate = IntegrationTestContextHolder.context.getBean(JdbcTemplate)
    }

    def "invalid JSON ends up in dead-letter queue after retries"() {
        given: "invalid JSON payload"
        def invalidJson = '{ "commandId": "invalid", "commandType": "CREATE_ACCOUNT"'

        when: "the invalid payload is produced to account.commands"
        kafkaTemplate.send("account.commands", invalidJson)

        then: "message ends up in dead-letter.queue within 15 seconds"
        def dlqMessages = consumeFromDeadLetterQueue(15)
        dlqMessages.any { it?.contains("invalid") || it?.contains("CREATE_ACCOUNT") }
    }

    def "unknown commandType ends up in dead-letter queue after retries"() {
        given: "valid JSON with unknown commandType"
        def commandId = UUID.randomUUID()
        def command = """
        {
            "commandId": "${commandId}",
            "commandType": "UNKNOWN_COMMAND",
            "data": "ignored"
        }
        """.stripIndent().trim()

        when: "the command is produced to account.commands"
        kafkaTemplate.send("account.commands", command)

        then: "message ends up in dead-letter.queue within 15 seconds"
        def dlqMessages = consumeFromDeadLetterQueue(15)
        dlqMessages.any { it?.contains(commandId.toString()) || it?.contains("UNKNOWN_COMMAND") }
    }

    private List<String> consumeFromDeadLetterQueue(int timeoutSeconds) {
        def props = new Properties()
        props.put("bootstrap.servers", "localhost:9092")
        props.put("group.id", "dlq-test-${UUID.randomUUID()}".toString())
        props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer")
        props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer")
        props.put("auto.offset.reset", "earliest")

        def consumer = new org.apache.kafka.clients.consumer.KafkaConsumer<String, String>(props)
        consumer.subscribe(["dead-letter.queue"])
        def messages = []
        def deadline = System.currentTimeMillis() + (timeoutSeconds * 1000)
        while (System.currentTimeMillis() < deadline) {
            def records = consumer.poll(java.time.Duration.ofSeconds(2))
            records.each { messages << it.value() }
            if (!messages.isEmpty()) break
        }
        consumer.close()
        return messages
    }
}
