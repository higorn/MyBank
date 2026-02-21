package com.mybank.accountprocessor.handler;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.mybank.accountprocessor.command.CreateAccountCommand;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;

@Component
public class CreateAccountHandler {

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;

    public CreateAccountHandler(JdbcTemplate jdbcTemplate, ObjectMapper objectMapper) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
    }

    @Transactional
    public void handle(CreateAccountCommand command) {
        UUID accountId = UUID.randomUUID();
        String accountNumber = "ACC" + accountId.toString().replace("-", "").substring(0, 31);
        Instant now = Instant.now();

        Timestamp timestamp = Timestamp.from(now);
        jdbcTemplate.update("""
                INSERT INTO accounts (id, customer_id, account_number, type, currency, balance, status, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, 0, 'ACTIVE', ?, ?)
                """,
                accountId,
                UUID.fromString(command.customerId()),
                accountNumber,
                command.type(),
                command.currency(),
                timestamp,
                timestamp
        );

        UUID eventId = UUID.randomUUID();
        ObjectNode payload = objectMapper.createObjectNode()
                .put("eventId", eventId.toString())
                .put("eventType", "ACCOUNT_CREATED")
                .put("accountId", accountId.toString())
                .put("accountNumber", accountNumber)
                .put("customerId", command.customerId())
                .put("type", command.type())
                .put("currency", command.currency())
                .put("createdAt", now.toString());

        jdbcTemplate.update("""
                INSERT INTO outbox (id, aggregate_type, aggregate_id, topic, payload, created_at)
                VALUES (?, 'account', ?, 'account.events', ?::jsonb, ?)
                """,
                eventId,
                accountId.toString(),
                payload.toString(),
                timestamp
        );
    }
}
