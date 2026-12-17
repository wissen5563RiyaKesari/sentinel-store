package com.meridian.sentinel.store.workflow;

import java.sql.Savepoint;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;

import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionSynchronizationManager;

final class UniqueInsert {
    private UniqueInsert() {
    }

    static boolean attempt(JdbcTemplate jdbc, Runnable insert) {
        requireTransaction();
        Boolean inserted = jdbc.execute((ConnectionCallback<Boolean>) connection -> {
            Savepoint savepoint = connection.setSavepoint();
            try {
                insert.run();
                return true;
            } catch (DataAccessException exception) {
                if (!isUniqueViolation(exception)) {
                    throw exception;
                }
                connection.rollback(savepoint);
                return false;
            } finally {
                try {
                    connection.releaseSavepoint(savepoint);
                } catch (SQLFeatureNotSupportedException ignored) {
                }
            }
        });
        if (inserted == null) {
            throw new IllegalStateException("Database did not report whether the row was inserted.");
        }
        return inserted;
    }

    static void requireTransaction() {
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("A caller-owned database transaction is required.");
        }
    }

    private static boolean isUniqueViolation(DataAccessException exception) {
        if (exception instanceof DuplicateKeyException) {
            return true;
        }
        for (Throwable cause = exception; cause != null; cause = cause.getCause()) {
            if (cause instanceof SQLException sqlException
                    && (sqlException.getErrorCode() == 1 || "23505".equals(sqlException.getSQLState()))) {
                return true;
            }
        }
        return false;
    }
}