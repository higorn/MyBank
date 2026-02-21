package com.mybank.accountprocessor

/**
 * Smoke test to verify the integration test setup.
 * Ensures Spring context loads with PostgreSQL, Kafka, Redis.
 * Requires infrastructure: cd infrastructure && docker-compose up -d
 */
class AccountProcessorIntegrationSmokeSpec extends BaseIntegrationSpec {

    def "Spring context loads with all services"() {
        expect:
        IntegrationTestContextHolder.context != null
    }
}
