package com.mybank.accountprocessor.handler;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.mybank.accountprocessor.command.CloseAccountCommand;

@Component
public class CloseAccountHandler {

    private final JdbcTemplate jdbcTemplate;
    private final ObjectMapper objectMapper;

    public CloseAccountHandler(JdbcTemplate jdbcTemplate, ObjectMapper objectMapper) {
        this.jdbcTemplate = jdbcTemplate;
        this.objectMapper = objectMapper;
    }

    @Transactional
    public void handle(CloseAccountCommand command) {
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
            throw new IllegalArgumentException("Account is already closed: " + command.accountId());
        }

        /*
         * TODO: check balance
        Object balanceObj = account.get("balance");
        BigDecimal balance = balanceObj != null && balanceObj instanceof BigDecimal
                ? (BigDecimal) balanceObj
                : new BigDecimal(balanceObj != null ? balanceObj.toString() : "0");
        if (balance.compareTo(BigDecimal.ZERO) != 0) {
            throw new IllegalArgumentException("Account has non-zero balance, cannot close: " + command.accountId());
        }
        */

        /*
         * TODO: check pending transactions
        Integer pendingCount = jdbcTemplate.queryForObject(
                """
                SELECT COUNT(*) FROM transactions
                WHERE (from_account_id = ? OR to_account_id = ?)
                AND (status != 'COMPLETED' OR completed_at IS NULL)
                """,
                Integer.class,
                accountId,
                accountId
        );
        if (pendingCount != null && pendingCount > 0) {
            throw new IllegalArgumentException("Account has pending transactions, cannot close: " + command.accountId());
        }
        */

        Instant now = Instant.now();
        Timestamp timestamp = Timestamp.from(now);
        jdbcTemplate.update(
                "UPDATE accounts SET status = 'CLOSED', closed_at = ?, updated_at = ? WHERE id = ?",
                timestamp,
                timestamp,
                accountId
        );

        UUID eventId = UUID.randomUUID();
        ObjectNode payload = objectMapper.createObjectNode()
                .put("eventId", eventId.toString())
                .put("eventType", "ACCOUNT_CLOSED")
                .put("accountId", accountId.toString())
                .put("closedAt", now.toString());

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
