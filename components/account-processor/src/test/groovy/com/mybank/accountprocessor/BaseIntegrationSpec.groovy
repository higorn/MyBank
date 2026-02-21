package com.mybank.accountprocessor

import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Import
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.test.context.ContextConfiguration
import spock.lang.Specification

/**
 * Base specification for integration tests.
 * Uses local containers (docker-compose) for PostgreSQL, Kafka, and Redis.
 *
 * Run BDD integration specs:
 *   1. Start infrastructure: cd infrastructure && docker-compose up -d
 *   2. Run tests: mvn test -Pintegration
 *
 * Note: @ContextConfiguration workaround for Spock 2.3 + Spring Boot 3
 * (see https://github.com/spockframework/spock/issues/1539)
 */
@SpringBootTest(
    classes = [AccountProcessorApplication],
    properties = ["spring.profiles.active=test"]
)
@ContextConfiguration
@Import(IntegrationTestContextHolder)
abstract class BaseIntegrationSpec extends Specification {

    def cleanup() {
        IntegrationTestContextHolder.context?.getBean(JdbcTemplate)?.with { JdbcTemplate jdbc ->
            jdbc.execute("DELETE FROM transactions")
            jdbc.execute("DELETE FROM outbox")
            jdbc.execute("DELETE FROM accounts")
        }
    }
}
