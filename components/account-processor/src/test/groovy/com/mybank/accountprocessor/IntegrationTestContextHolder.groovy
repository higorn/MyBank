package com.mybank.accountprocessor

import org.springframework.context.ApplicationContext
import org.springframework.context.ApplicationContextAware
import org.springframework.stereotype.Component

/**
 * Holds the ApplicationContext for integration tests.
 * Used as a workaround for Spock's unreliable @Autowired injection with Spring.
 */
@Component
class IntegrationTestContextHolder implements ApplicationContextAware {

    static ApplicationContext context

    @Override
    void setApplicationContext(ApplicationContext applicationContext) {
        context = applicationContext
    }
}
