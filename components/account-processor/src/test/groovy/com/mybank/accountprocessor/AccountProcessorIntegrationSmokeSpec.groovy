package com.mybank.accountprocessor

/**
 * Smoke test to verify the integration test setup.
 * Ensures Spring context loads with PostgreSQL, Kafka, Redis.
 * Requires infrastructure: cd infrastructure && docker-compose up -d
 * Requires Java 17: export JAVA_HOME=/path/to/jdk17
 */
class AccountProcessorIntegrationSmokeSpec extends BaseIntegrationSpec {

    def "Spring context loads with all services"() {
        expect:
        IntegrationTestContextHolder.context != null
    }
}
