package com.mybank.accountapi

import com.mybank.accountprocessor.AccountProcessorApplication
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.boot.test.web.client.TestRestTemplate
import org.springframework.http.HttpEntity
import org.springframework.http.HttpHeaders
import org.springframework.http.HttpStatus
import org.springframework.http.MediaType
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.test.context.ActiveProfiles
import org.springframework.test.context.DynamicPropertyRegistry
import org.springframework.test.context.DynamicPropertySource
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.KafkaContainer
import org.testcontainers.containers.PostgreSQLContainer
import org.testcontainers.junit.jupiter.Container
import org.testcontainers.junit.jupiter.Testcontainers
import org.testcontainers.utility.DockerImageName
import spock.lang.Specification

import java.util.concurrent.TimeUnit

import static org.awaitility.Awaitility.await

/**
 * BDD integration spec: full flow Account API → Kafka → Account Processor → DB.
 * Uses Testcontainers for Kafka, PostgreSQL, and Redis.
 *
 * Prerequisite: mvn install in account-processor (so it's in local repo).
 */
@Testcontainers
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    classes = [AccountApiApplication, AccountProcessorApplication]
)
@ActiveProfiles("integration")
@org.springframework.context.annotation.Import(com.mybank.accountapi.IntegrationTestContextHolder)
class AccountApiIntegrationSpec extends Specification {

    @Container
    static PostgreSQLContainer postgres = new PostgreSQLContainer(DockerImageName.parse("postgres:15-alpine"))
            .withDatabaseName("banking")
            .withUsername("banking")
            .withPassword("banking")

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.5.0"))

    @Container
    static GenericContainer redis = new GenericContainer(DockerImageName.parse("redis:7-alpine"))
            .withExposedPorts(6379)

    static {
        // Ensure containers are started before Spring context loads (required for @DynamicPropertySource)
        postgres.start()
        kafka.start()
        redis.start()
    }

    @Autowired
    TestRestTemplate restTemplate

    JdbcTemplate jdbcTemplate

    def setup() {
        jdbcTemplate = com.mybank.accountapi.IntegrationTestContextHolder.context.getBean(JdbcTemplate)
    }

    def cleanup() {
        jdbcTemplate?.execute("DELETE FROM transactions")
        jdbcTemplate?.execute("DELETE FROM outbox")
        jdbcTemplate?.execute("DELETE FROM accounts")
    }

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", { postgres.getJdbcUrl() })
        registry.add("spring.datasource.username", { postgres.getUsername() })
        registry.add("spring.datasource.password", { postgres.getPassword() })
        registry.add("spring.kafka.bootstrap-servers", { kafka.getBootstrapServers() })
        registry.add("spring.data.redis.host", { redis.getHost() })
        registry.add("spring.data.redis.port", { redis.getMappedPort(6379).toString() })
        registry.add("camel.component.kafka.brokers", { kafka.getBootstrapServers() })
    }

    def "POST /accounts produces command consumed by Account Processor and persists to DB"() {
        given: "a valid CreateAccountRequest and idempotency key"
        def customerId = UUID.randomUUID()
        def idempotencyKey = UUID.randomUUID()
        def body = """
        {
            "customerId": "${customerId}",
            "type": "CHECKING",
            "currency": "USD"
        }
        """.stripIndent().trim()
        def headers = new HttpHeaders()
        headers.setContentType(MediaType.APPLICATION_JSON)
        headers.set("X-Idempotency-Key", idempotencyKey.toString())

        when: "POST /accounts is called"
        def response = restTemplate.postForEntity("/accounts", new HttpEntity(body, headers), Map)

        then: "response is 202 Accepted"
        response.statusCode == HttpStatus.ACCEPTED
        response.body.commandId != null

        and: "account row exists in DB within 10 seconds"
        await().atMost(10, TimeUnit.SECONDS)
                .until { jdbcTemplate.queryForList("SELECT * FROM accounts WHERE customer_id = ?", customerId).size() >= 1 }

        and: "outbox row exists for account.events"
        def outbox = jdbcTemplate.queryForList("SELECT * FROM outbox WHERE payload::text LIKE ?", "%${customerId}%")
        outbox.size() >= 1
        outbox.any { it.payload?.toString()?.contains("ACCOUNT_CREATED") }
    }

    def "PUT /accounts/{id} produces UpdateAccountCommand consumed by processor"() {
        given: "an existing account created via POST"
        def (accountId, customerId) = createAccountViaApi()
        def idempotencyKey = UUID.randomUUID()
        def body = '{"status":"FROZEN"}'
        def headers = new HttpHeaders()
        headers.setContentType(MediaType.APPLICATION_JSON)
        headers.set("X-Idempotency-Key", idempotencyKey.toString())

        when: "PUT /accounts/{id} is called"
        def response = restTemplate.exchange(
                "/accounts/${accountId}",
                org.springframework.http.HttpMethod.PUT,
                new HttpEntity(body, headers),
                Map
        )

        then: "response is 202 Accepted"
        response.statusCode == HttpStatus.ACCEPTED

        and: "account status is FROZEN within 10 seconds"
        await().atMost(10, TimeUnit.SECONDS)
                .until { jdbcTemplate.queryForObject("SELECT status FROM accounts WHERE id = ?", String, accountId) == "FROZEN" }
    }

    def "DELETE /accounts/{id} produces CloseAccountCommand consumed by processor"() {
        given: "an existing account with balance=0"
        def (accountId, _) = createAccountViaApi()
        def idempotencyKey = UUID.randomUUID()
        def headers = new HttpHeaders()
        headers.set("X-Idempotency-Key", idempotencyKey.toString())

        when: "DELETE /accounts/{id} is called"
        def response = restTemplate.exchange(
                "/accounts/${accountId}",
                org.springframework.http.HttpMethod.DELETE,
                new HttpEntity(headers),
                Map
        )

        then: "response is 202 Accepted"
        response.statusCode == HttpStatus.ACCEPTED

        and: "account status is CLOSED within 10 seconds"
        await().atMost(10, TimeUnit.SECONDS)
                .until { jdbcTemplate.queryForObject("SELECT status FROM accounts WHERE id = ?", String, accountId) == "CLOSED" }
    }

    private List createAccountViaApi() {
        def customerId = UUID.randomUUID()
        def idempotencyKey = UUID.randomUUID()
        def body = """
        {
            "customerId": "${customerId}",
            "type": "CHECKING",
            "currency": "USD"
        }
        """.stripIndent().trim()
        def headers = new HttpHeaders()
        headers.setContentType(MediaType.APPLICATION_JSON)
        headers.set("X-Idempotency-Key", idempotencyKey.toString())

        restTemplate.postForEntity("/accounts", new HttpEntity(body, headers), Map)

        await().atMost(10, TimeUnit.SECONDS)
                .until { jdbcTemplate.queryForList("SELECT id FROM accounts WHERE customer_id = ?", customerId).size() >= 1 }

        def accounts = jdbcTemplate.queryForList("SELECT id FROM accounts WHERE customer_id = ?", customerId)
        def accountId = accounts[0].id
        return [accountId, customerId]
    }
}
