package com.mybank.accountapi.producer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mybank.accountapi.dto.CreateAccountRequest;
import com.mybank.accountapi.dto.CreateAccountResponse;
import com.mybank.accountapi.dto.CloseAccountResponse;
import com.mybank.accountapi.dto.UpdateAccountRequest;
import com.mybank.accountapi.dto.UpdateAccountResponse;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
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

    public UpdateAccountResponse sendUpdateAccountCommand(String idempotencyKey, UUID accountId, UpdateAccountRequest request) {
        String key = Objects.requireNonNull(idempotencyKey, "idempotencyKey must not be null");
        try {
            Map<String, Object> command = new HashMap<>();
            command.put("commandId", key);
            command.put("commandType", "UPDATE_ACCOUNT");
            command.put("accountId", Objects.requireNonNull(accountId, "accountId must not be null").toString());
            if (request.status() != null) {
                command.put("status", request.status());
            }
            String payload = objectMapper.writeValueAsString(command);
            kafkaTemplate.send(TOPIC, key, payload);
            return new UpdateAccountResponse(UUID.fromString(key));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize UpdateAccountCommand", e);
        }
    }

    public CloseAccountResponse sendCloseAccountCommand(String idempotencyKey, UUID accountId) {
        String key = Objects.requireNonNull(idempotencyKey, "idempotencyKey must not be null");
        try {
            Map<String, Object> command = Map.of(
                    "commandId", key,
                    "commandType", "CLOSE_ACCOUNT",
                    "accountId", Objects.requireNonNull(accountId, "accountId must not be null").toString()
            );
            String payload = objectMapper.writeValueAsString(command);
            kafkaTemplate.send(TOPIC, key, payload);
            return new CloseAccountResponse(UUID.fromString(key));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize CloseAccountCommand", e);
        }
    }
}
