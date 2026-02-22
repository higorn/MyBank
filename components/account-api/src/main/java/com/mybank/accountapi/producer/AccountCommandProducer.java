package com.mybank.accountapi.producer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mybank.accountapi.dto.CreateAccountRequest;
import com.mybank.accountapi.dto.CreateAccountResponse;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.UUID;

@Service
public class AccountCommandProducer {

    private static final String TOPIC = "account.commands";

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public AccountCommandProducer(KafkaTemplate<String, String> kafkaTemplate, ObjectMapper objectMapper) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    public CreateAccountResponse sendCreateAccountCommand(String idempotencyKey, CreateAccountRequest request) {
        try {
            Map<String, Object> command = Map.of(
                    "commandId", idempotencyKey,
                    "commandType", "CREATE_ACCOUNT",
                    "customerId", request.customerId().toString(),
                    "type", request.type(),
                    "currency", request.currency()
            );
            String payload = objectMapper.writeValueAsString(command);
            kafkaTemplate.send(TOPIC, idempotencyKey, payload);
            return new CreateAccountResponse(UUID.fromString(idempotencyKey), null);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize CreateAccountCommand", e);
        }
    }
}
