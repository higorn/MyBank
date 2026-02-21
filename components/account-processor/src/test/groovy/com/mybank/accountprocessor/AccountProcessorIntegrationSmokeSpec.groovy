package com.mybank.accountprocessor

import org.springframework.beans.factory.annotation.Autowired
import org.springframework.context.ApplicationContext
import spock.lang.Specification

/**
 * Smoke test to verify the integration test setup.
 * Ensures Spring context loads with Testcontainers (PostgreSQL, Kafka, Redis).
 */
class AccountProcessorIntegrationSmokeSpec extends BaseIntegrationSpec {

    @Autowired
    ApplicationContext applicationContext

    def "Spring context loads with all containers"() {
        expect:
        applicationContext != null
    }
}
