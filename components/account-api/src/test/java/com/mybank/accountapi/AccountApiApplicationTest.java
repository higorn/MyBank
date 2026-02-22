package com.mybank.accountapi;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.ActiveProfiles;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * BDD-style test: verifies the Account API application context loads successfully.
 * Uses embedded Kafka for tests (no Docker required).
 */
@EmbeddedKafka(partitions = 1)
@SpringBootTest(classes = AccountApiApplication.class)
@ActiveProfiles("test")
class AccountApiApplicationTest {

    @Autowired
    KafkaTemplate<String, String> kafkaTemplate;

    @Test
    void applicationContextLoadsSuccessfully() {
        assertThat(kafkaTemplate).isNotNull();
    }
}
