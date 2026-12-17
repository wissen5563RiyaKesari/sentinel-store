package com.meridian.sentinel.store.export;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.Statement;
import java.util.Arrays;

import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;

class ExportRepositoryTest {
    @Test
    void rejectsInvalidSchemaIdentifierBeforeSqlExecution() {
        JdbcTemplate jdbc = mockPostgresJdbc();
        ExportRepository repository = new ExportRepository(jdbc);

        assertThrows(IllegalArgumentException.class, () -> repository.export("public;DROP TABLE x",
                ExportRepository.ExportView.OUTCOME, Path.of("target", "invalid.csv")));
    }

    @Test
    void writesOutcomeHeadersAndCrLf() throws Exception {
        JdbcTemplate jdbc = mockPostgresJdbc();
        Connection connection = mock(Connection.class);
        Statement setStatement = mock(Statement.class);
        PreparedStatement query = mock(PreparedStatement.class);
        ResultSet result = mock(ResultSet.class);
        ResultSetMetaData metadata = mock(ResultSetMetaData.class);
        DatabaseMetaData databaseMetadata = mock(DatabaseMetaData.class);
        when(connection.getMetaData()).thenReturn(databaseMetadata);
        when(databaseMetadata.getDatabaseProductName()).thenReturn("PostgreSQL");
        when(connection.createStatement()).thenReturn(setStatement);
        when(connection.prepareStatement("SELECT * FROM \"public\".V_OUTCOME_EXPORT")).thenReturn(query);
        when(query.executeQuery()).thenReturn(result);
        when(result.getMetaData()).thenReturn(metadata);
        when(metadata.getColumnCount()).thenReturn(6);
        when(metadata.getColumnLabel(1)).thenReturn("messageId");
        when(metadata.getColumnLabel(2)).thenReturn("recordIndex");
        when(metadata.getColumnLabel(3)).thenReturn("eventKey");
        when(metadata.getColumnLabel(4)).thenReturn("outcome");
        when(metadata.getColumnLabel(5)).thenReturn("reasonCode");
        when(metadata.getColumnLabel(6)).thenReturn("createdTs");
        when(result.next()).thenReturn(true, false);
        when(result.getObject(1)).thenReturn("M-1");
        when(result.getObject(2)).thenReturn("*");
        when(result.getObject(3)).thenReturn("");
        when(result.getObject(4)).thenReturn("REJECT_ENVELOPE");
        when(result.getObject(5)).thenReturn("ENV_INVALID");
        when(result.getObject(6)).thenReturn("2026-11-02T19:00:00Z");
        when(jdbc.execute(any(ConnectionCallback.class))).thenAnswer(invocation -> {
            ConnectionCallback<?> callback = invocation.getArgument(0);
            return callback.doInConnection(connection);
        });

        ExportRepository repository = new ExportRepository(jdbc);
        Path destination = Path.of("target", "phase5-outcome.csv");
        repository.export("public", ExportRepository.ExportView.OUTCOME, destination);

        verify(setStatement).execute("SET search_path TO \"public\"");
        verify(connection).prepareStatement("SELECT * FROM \"public\".V_OUTCOME_EXPORT");
        String csv = Files.readString(destination, StandardCharsets.UTF_8);
        assertTrue(csv.startsWith("messageId,recordIndex,eventKey,outcome,reasonCode,createdTs\r\n"));
        assertTrue(csv.contains("M-1,*,,REJECT_ENVELOPE,ENV_INVALID,2026-11-02T19:00:00Z\r\n"));
    }

    @Test
    void hasStableViewHeadersAndClosedValuesAreNotComputedClientSide() {
        assertEquals(Arrays.asList("messageId", "recordIndex", "eventKey", "outcome", "reasonCode", "createdTs"),
                Arrays.asList(ExportRepository.ExportView.OUTCOME.headers()));
        assertEquals(Arrays.asList("eventKey", "workflowCode", "status", "closed", "versions", "lastModified"),
                Arrays.asList(ExportRepository.ExportView.STATE.headers()));
        assertEquals(Arrays.asList("messageId", "recordIndex", "eventKey", "failureClass", "reasonCode", "caseState", "replayOutcome"),
                Arrays.asList(ExportRepository.ExportView.HOSPITAL.headers()));
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private static JdbcTemplate mockPostgresJdbc() {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        Connection connection = mock(Connection.class);
        DatabaseMetaData metadata = mock(DatabaseMetaData.class);
        Statement statement = mock(Statement.class);
        try {
            when(connection.getMetaData()).thenReturn(metadata);
            when(metadata.getDatabaseProductName()).thenReturn("PostgreSQL");
            when(connection.createStatement()).thenReturn(statement);
        } catch (java.sql.SQLException exception) {
            throw new RuntimeException(exception);
        }
        when(jdbc.execute(any(ConnectionCallback.class))).thenAnswer(invocation -> {
            ConnectionCallback<?> callback = invocation.getArgument(0);
            try {
                return callback.doInConnection(connection);
            } catch (Exception exception) {
                throw new RuntimeException(exception);
            }
        });
        return jdbc;
    }
}
