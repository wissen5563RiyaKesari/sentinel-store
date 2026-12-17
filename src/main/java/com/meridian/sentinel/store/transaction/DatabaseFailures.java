package com.meridian.sentinel.store.transaction;

import java.sql.SQLException;
import java.sql.SQLNonTransientConnectionException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientConnectionException;

import org.springframework.dao.DataAccessResourceFailureException;

public final class DatabaseFailures {
    private DatabaseFailures() {
    }

    public static boolean isConnectionFailure(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof DataAccessResourceFailureException
                    || cause instanceof SQLNonTransientConnectionException
                    || cause instanceof SQLTransientConnectionException
                    || cause instanceof SQLRecoverableException) {
                return true;
            }
            if (cause instanceof SQLException exception) {
                for (SQLException current = exception; current != null; current = current.getNextException()) {
                    String state = current.getSQLState();
                    if ((state != null && (state.startsWith("08") || state.startsWith("57P0") || state.equals("40003")))
                            || current.getErrorCode() == 17002 || current.getErrorCode() == 17008
                            || current.getErrorCode() == 17410) {
                        return true;
                    }
                }
            }
        }
        return false;
    }
}