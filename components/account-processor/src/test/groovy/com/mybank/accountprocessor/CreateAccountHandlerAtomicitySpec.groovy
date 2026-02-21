package com.mybank.accountprocessor

import com.mybank.accountprocessor.command.CreateAccountCommand
import com.mybank.accountprocessor.handler.CreateAccountHandler
import org.springframework.boot.test.context.SpringBootTest
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.context.annotation.Import
import org.springframework.context.annotation.Primary
import org.springframework.context.annotation.Profile
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.test.context.ActiveProfiles
import org.springframework.test.context.ContextConfiguration
import org.springframework.test.context.TestPropertySource
import spock.lang.Specification

/**
 * Test Case 2: Atomicity – when the outbox insert fails, the account insert is rolled back.
 * Both inserts must be in the same transaction.
 */
@SpringBootTest(classes = [AccountProcessorApplication, AtomicityTestConfig], properties = ["spring.profiles.active=createaccount-handler-test,atomicity-test"])
@ActiveProfiles(["createaccount-handler-test", "atomicity-test"])
@TestPropertySource(properties = ["spring.datasource.url=jdbc:h2:mem:banking-atomicity;MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1;INIT=CREATE DOMAIN IF NOT EXISTS jsonb AS text"])
@ContextConfiguration
@Import(IntegrationTestContextHolder)
class CreateAccountHandlerAtomicitySpec extends Specification {

    CreateAccountHandler handler
    JdbcTemplate jdbcTemplate

    def setup() {
        handler = IntegrationTestContextHolder.context.getBean(CreateAccountHandler)
        jdbcTemplate = IntegrationTestContextHolder.context.getBean("realJdbcTemplate", JdbcTemplate)
    }

    def "when outbox insert fails, account insert is rolled back"() {
        given: "a valid CreateAccountCommand"
        def command = new CreateAccountCommand(
                "550e8400-e29b-41d4-a716-446655440001",
                "CREATE_ACCOUNT",
                "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
                "SAVINGS",
                "EUR"
        )

        when: "handler processes the command (outbox insert will fail)"
        handler.handle(command)

        then: "exception is thrown"
        thrown(RuntimeException)

        and: "no account row was committed (transaction rolled back)"
        def accounts = jdbcTemplate.queryForList("SELECT * FROM accounts")
        accounts.isEmpty()

        and: "no outbox row was committed"
        def outbox = jdbcTemplate.queryForList("SELECT * FROM outbox")
        outbox.isEmpty()
    }
}

@Configuration
@Profile("atomicity-test")
class AtomicityTestConfig {

    @Bean
    @Primary
    JdbcTemplate jdbcTemplate(JdbcTemplate realJdbcTemplate) {
        return new FailingOnSecondUpdateJdbcTemplate(realJdbcTemplate)
    }

    @Bean("realJdbcTemplate")
    JdbcTemplate realJdbcTemplate(javax.sql.DataSource dataSource) {
        return new JdbcTemplate(dataSource)
    }
}
