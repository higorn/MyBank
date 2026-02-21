package com.mybank.accountprocessor;

import org.apache.camel.builder.RouteBuilder;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Profile;

/**
 * Test-only route for simulating Kafka message flow without real Kafka.
 * Allows integration testing of the full handler chain via direct: endpoint.
 */
@TestConfiguration
@Profile("kafka-route-test")
public class TestRouteConfiguration {

    @Bean
    public RouteBuilder testAccountCommandRoute() {
        return new RouteBuilder() {
            @Override
            public void configure() {
                from("direct:testAccountCommand")
                        .convertBodyTo(String.class)
                        .to("bean:accountCommandRouter?method=route");
            }
        };
    }
}
