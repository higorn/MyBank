package com.mybank.accountprocessor.configuration;

import org.apache.camel.component.redis.processor.idempotent.SpringRedisStringIdempotentRepository;
import org.apache.camel.spi.IdempotentRepository;
import org.apache.camel.support.processor.idempotent.MemoryIdempotentRepository;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.StringRedisTemplate;

/**
 * Configures idempotency for account commands.
 * Uses Redis when available; falls back to in-memory for tests that exclude Redis.
 */
@Configuration
public class IdempotencyConfiguration {

    private static final String REPOSITORY_NAME = "account-commands";

    @Bean
    @ConditionalOnBean(StringRedisTemplate.class)
    public IdempotentRepository idempotentRepository(StringRedisTemplate redisTemplate) {
        return SpringRedisStringIdempotentRepository.redisIdempotentRepository(redisTemplate, REPOSITORY_NAME);
    }

    @Bean
    @ConditionalOnMissingBean(IdempotentRepository.class)
    public IdempotentRepository memoryIdempotentRepository() {
        return MemoryIdempotentRepository.memoryIdempotentRepository(1000);
    }
}
