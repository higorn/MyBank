package com.mybank.accountprocessor;

import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.spi.IdempotentRepository;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Profile;

/**
 * Test-only route for simulating Kafka message flow without real Kafka.
 * Mirrors production route including idempotency (uses same IdempotentRepository bean).
 */
@TestConfiguration
@Profile("kafka-route-test")
public class TestRouteConfiguration {

    @Bean
    public RouteBuilder testAccountCommandRoute(IdempotentRepository idempotentRepository) {
        return new RouteBuilder() {
            @Override
            public void configure() {
                onException(Exception.class)
                        .maximumRedeliveries(3)
                        .redeliveryDelay(100)
                        .to("{{camel.dlq.uri}}");

                from("direct:testAccountCommand")
                        .convertBodyTo(String.class)
                        .setHeader("commandId").jsonpath("$.commandId")
                        .idempotentConsumer(header("commandId"), idempotentRepository)
                        .to("bean:accountCommandRouter?method=route");
            }
        };
    }
}
