package com.meridian.sentinel.store.report;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.Date;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.Statement;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.springframework.core.io.DefaultResourceLoader;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;

class ReportRepositoryTest {
    private static Connection activeConnection;
    @Test
    void loadsAllSixReportResources() {
        ReportRepository repository = repository("PostgreSQL");
        repository.validateQueryResources();
    }

    @Test
    void rejectedReportUsesSourceAndUtcDateParameters() throws Exception {
        JdbcTemplate jdbc = mockJdbc("PostgreSQL");
        Connection connection = activeConnection;
        PreparedStatement statement = mock(PreparedStatement.class);
        ResultSet result = mock(ResultSet.class);
        ResultSetMetaData metadata = mock(ResultSetMetaData.class);
        when(connection.prepareStatement(any(String.class))).thenReturn(statement);
        when(statement.executeQuery()).thenReturn(result);
        when(result.getMetaData()).thenReturn(metadata);
        when(metadata.getColumnCount()).thenReturn(1);
        when(metadata.getColumnLabel(1)).thenReturn("reason_code");
        when(result.next()).thenReturn(true, false);
        when(result.getObject(1)).thenReturn("SCHEMA_MISSING:ownerUid");

        ReportRepository repository = new ReportRepository(jdbc, new DefaultResourceLoader());
        List<Map<String, Object>> rows = repository.rejectedBySourceAndDay(
                "public", "LIMITGUARD", LocalDate.of(2026, 11, 2));

        assertEquals(1, rows.size());
        verify(statement).setObject(1, "LIMITGUARD");
        verify(statement).setObject(2, Date.valueOf("2026-11-02"));
    }

    @Test
    void q6UsesEightDateParametersInFourRanges() throws Exception {
        JdbcTemplate jdbc = mockJdbc("PostgreSQL");
        Connection connection = activeConnection;
        PreparedStatement statement = mock(PreparedStatement.class);
        ResultSet result = mock(ResultSet.class);
        ResultSetMetaData metadata = mock(ResultSetMetaData.class);
        when(connection.prepareStatement(any(String.class))).thenReturn(statement);
        when(statement.executeQuery()).thenReturn(result);
        when(result.getMetaData()).thenReturn(metadata);
        when(metadata.getColumnCount()).thenReturn(0);
        when(result.next()).thenReturn(false);

        ReportRepository repository = new ReportRepository(jdbc, new DefaultResourceLoader());
        repository.dailySourceCounts("public", LocalDate.of(2026, 11, 2), LocalDate.of(2026, 11, 4));

        verify(statement).setObject(1, Date.valueOf("2026-11-02"));
        verify(statement).setObject(8, Date.valueOf("2026-11-04"));
    }

    @Test
    void rejectsInvalidSchemaRangeAndLongEventKey() {
        ReportRepository repository = repository("PostgreSQL");

        assertThrows(IllegalArgumentException.class,
                () -> repository.rejectedBySourceAndDay("public;DROP TABLE", "LIMITGUARD", LocalDate.of(2026, 11, 2)));
        assertThrows(IllegalArgumentException.class,
                () -> repository.dailySourceCounts("public", LocalDate.of(2026, 11, 4), LocalDate.of(2026, 11, 2)));
        assertThrows(IllegalArgumentException.class,
                () -> repository.eventVersions("public", "X".repeat(65)));
    }

    private static ReportRepository repository(String product) {
        return new ReportRepository(mockJdbc(product), new DefaultResourceLoader());
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private static JdbcTemplate mockJdbc(String product) {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        Connection connection = mock(Connection.class);
        activeConnection = connection;
        java.sql.DatabaseMetaData metadata = mock(java.sql.DatabaseMetaData.class);
        Statement statement = mock(Statement.class);
        try {
            when(connection.getMetaData()).thenReturn(metadata);
            when(metadata.getDatabaseProductName()).thenReturn(product);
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
