package com.mybank.accountprocessor;

import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Profile;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * Testcontainers configuration for Redis (idempotency tests).
 * Active for kafka-route-test when kafka-route-test-local is NOT active.
 * Requires Docker. For local Redis without Docker, use profile kafka-route-test-local.
 */
@TestConfiguration
@Profile("kafka-route-test & !kafka-route-test-local")
public class RedisTestcontainersConfiguration {

    @Bean
    @ServiceConnection(name = "redis")
    public GenericContainer<?> redisContainer() {
        return new GenericContainer<>(DockerImageName.parse("redis:7-alpine"))
                .withExposedPorts(6379);
    }
}
