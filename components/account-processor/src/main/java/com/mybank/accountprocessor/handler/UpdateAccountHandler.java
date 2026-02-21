package com.mybank.accountprocessor.handler;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.mybank.accountprocessor.command.UpdateAccountCommand;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@Component
public class UpdateAccountHandler {

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;

    public UpdateAccountHandler(JdbcTemplate jdbcTemplate, ObjectMapper objectMapper) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
    }

    @Transactional
    public void handle(UpdateAccountCommand command) {
        UUID accountId = UUID.fromString(command.accountId());

        List<Map<String, Object>> rows = jdbcTemplate.queryForList(
                "SELECT id, status, closed_at FROM accounts WHERE id = ?",
                accountId
        );
        if (rows.isEmpty()) {
            throw new IllegalArgumentException("Account not found: " + command.accountId());
        }
        Map<String, Object> account = rows.get(0);
        if (account.get("closed_at") != null) {
            throw new IllegalArgumentException("Account is closed: " + command.accountId());
        }

        if (command.status() == null || command.status().isBlank()) {
            return;
        }

        Instant now = Instant.now();
        Timestamp timestamp = Timestamp.from(now);
        jdbcTemplate.update(
                "UPDATE accounts SET status = ?, updated_at = ? WHERE id = ?",
                command.status(),
                timestamp,
                accountId
        );

        UUID eventId = UUID.randomUUID();
        ObjectNode payload = objectMapper.createObjectNode()
                .put("eventId", eventId.toString())
                .put("eventType", "ACCOUNT_UPDATED")
                .put("accountId", accountId.toString())
                .put("status", command.status())
                .put("updatedAt", now.toString());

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
