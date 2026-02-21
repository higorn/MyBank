package com.mybank.accountprocessor;

import org.apache.camel.builder.RouteBuilder;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
public class AccountProcessorApplication {

    public static void main(String[] args) {
        SpringApplication.run(AccountProcessorApplication.class, args);
    }

    @Bean
    public RouteBuilder accountCommandsRoute() {
        return new RouteBuilder() {
            @Override
            public void configure() {
                from("kafka:account.commands?groupId=account-processor")
                        .convertBodyTo(String.class)
                        .to("bean:accountCommandRouter?method=route");
            }
        };
    }
}
