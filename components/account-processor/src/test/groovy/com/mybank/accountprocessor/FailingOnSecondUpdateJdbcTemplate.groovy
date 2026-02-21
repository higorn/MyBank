package com.mybank.accountprocessor

import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.jdbc.core.PreparedStatementCreator
import org.springframework.jdbc.core.PreparedStatementSetter
import org.springframework.jdbc.support.KeyHolder

import java.sql.Connection

/**
 * JdbcTemplate decorator that throws RuntimeException on the second update call.
 * Used to test transaction rollback when the outbox insert fails.
 */
class FailingOnSecondUpdateJdbcTemplate extends JdbcTemplate {

    private final JdbcTemplate delegate
    private int updateCallCount = 0

    FailingOnSecondUpdateJdbcTemplate(JdbcTemplate delegate) {
        super(delegate.dataSource)
        this.delegate = delegate
    }

    @Override
    int update(String sql, Object... args) {
        if (++updateCallCount == 2) {
            throw new RuntimeException("Simulated outbox insert failure")
        }
        return delegate.update(sql, args)
    }
}
