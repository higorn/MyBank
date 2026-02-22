package com.mybank.accountapi

import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.test.context.EmbeddedKafka
import org.springframework.test.context.ActiveProfiles
import spock.lang.Specification

/**
 * BDD spec: verifies the Account API application context loads successfully.
 * Uses embedded Kafka for tests (no Docker required).
 */
@EmbeddedKafka(partitions = 1)
@SpringBootTest(classes = [AccountApiApplication])
@ActiveProfiles("test")
class AccountApiApplicationSpec extends Specification {

    @Autowired
    KafkaTemplate<String, String> kafkaTemplate

    def "application context loads successfully"() {
        expect: "Spring context is initialized and KafkaTemplate is available"
        kafkaTemplate != null
    }
}
