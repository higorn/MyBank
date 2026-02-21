package com.mybank.accountprocessor

import org.springframework.boot.test.context.SpringBootTest
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.PostgreSQLContainer
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.utility.DockerImageName
import spock.lang.Specification
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers

/**
 * Base specification for integration tests.
 * Uses Testcontainers for PostgreSQL, Kafka, and Redis.
 * No mocking of Camel - real infrastructure is used.
 */
@SpringBootTest(
    classes = [AccountProcessorApplication],
    properties = ["spring.profiles.active=test"]
)
@Testcontainers
abstract class BaseIntegrationSpec extends Specification {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>(
        DockerImageName.parse("postgres:15-alpine")
    )
        .withDatabaseName("banking")
        .withUsername("banking")
        .withPassword("banking")

    @Container
    static KafkaContainer kafka = new KafkaContainer(
        DockerImageName.parse("apache/kafka:3.6.0")
    )

    @Container
    static GenericContainer<?> redis = new GenericContainer<>(
        DockerImageName.parse("redis:7-alpine")
    )
        .withExposedPorts(6379)

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl)
        registry.add("spring.datasource.username", postgres::getUsername)
        registry.add("spring.datasource.password", postgres::getPassword)
        registry.add("spring.data.redis.host", redis::getHost)
        registry.add("spring.data.redis.port", () -> redis.getMappedPort(6379).toString())
        registry.add("camel.component.kafka.brokers", () -> kafka.getBootstrapServers())
    }
}
