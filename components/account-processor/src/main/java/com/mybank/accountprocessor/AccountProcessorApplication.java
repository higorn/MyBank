package com.mybank.accountprocessor;

import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.spi.IdempotentRepository;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
public class AccountProcessorApplication {

    public static void main(String[] args) {
        SpringApplication.run(AccountProcessorApplication.class, args);
    }

    @Bean
    public RouteBuilder accountCommandsRoute(IdempotentRepository idempotentRepository) {
        return new RouteBuilder() {
            @Override
            public void configure() {
                onException(Exception.class)
                        .maximumRedeliveries(3)
                        .redeliveryDelay(1000)
                        .to("{{camel.dlq.uri}}");

                from("kafka:account.commands?groupId=account-processor")
                        .convertBodyTo(String.class)
                        .setHeader("commandId").jsonpath("$.commandId")
                        .idempotentConsumer(header("commandId"), idempotentRepository)
                        .to("bean:accountCommandRouter?method=route");
            }
        };
    }
}
