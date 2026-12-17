package com.meridian.sentinel.store.schema;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Locale;
import java.util.regex.Pattern;

import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;

public final class SchemaContext {
    private static final Pattern SCHEMA_PATTERN = Pattern.compile("[A-Za-z_][A-Za-z0-9_$]*");

    private SchemaContext() {
    }

    public static <T> T execute(JdbcTemplate jdbc, String schema, SchemaQuery<T> query) {
        validateSchema(schema);
        return jdbc.execute((ConnectionCallback<T>) connection -> {
            Selection selection = select(connection, schema);
            try {
                return query.query(connection, selection);
            } catch (SQLException exception) {
                throw new IllegalStateException("Failed to execute on schema " + schema, exception);
            }
        });
    }

    public static Selection select(Connection connection, String schema) throws SQLException {
        validateSchema(schema);
        String product = connection.getMetaData().getDatabaseProductName();
        if (product != null && product.toLowerCase(Locale.ROOT).contains("postgresql")) {
            try (Statement statement = connection.createStatement()) {
                statement.execute("SET search_path TO \"" + schema.replace("\"", "\"\"") + "\"");
            }
            return new Selection("PostgreSQL", "\"" + schema.replace("\"", "\"\"") + "\".");
        }
        if (product != null && product.toLowerCase(Locale.ROOT).contains("oracle")) {
            String oracleSchema = oracleSchemaName(schema);
            try (Statement statement = connection.createStatement()) {
                statement.execute("ALTER SESSION SET CURRENT_SCHEMA = " + oracleSchema);
            }
            return new Selection("Oracle", oracleSchema + ".");
        }
        throw new IllegalArgumentException("Unsupported database for schema selection: " + product);
    }

    public static String oracleSchemaName(String schema) {
        validateSchema(schema);
        return "public".equalsIgnoreCase(schema) ? "SENTINEL" : schema.toUpperCase(Locale.ROOT);
    }

    public static void validateSchema(String schema) {
        if (schema == null || schema.isBlank()) {
            throw new IllegalArgumentException("Schema must be explicitly supplied.");
        }
        if (!SCHEMA_PATTERN.matcher(schema).matches()) {
            throw new IllegalArgumentException("Invalid schema identifier: " + schema);
        }
    }

    @FunctionalInterface
    public interface SchemaQuery<T> {
        T query(Connection connection, Selection selection) throws SQLException;
    }

    public record Selection(String database, String qualification) {
    }
}
