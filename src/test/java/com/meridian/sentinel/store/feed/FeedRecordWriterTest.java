package com.meridian.sentinel.store.feed;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.io.IOException;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.meridian.sentinel.store.archive.ArchiveWriter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.core.io.DefaultResourceLoader;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.support.TransactionSynchronizationManager;

class FeedRecordWriterTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    void requiresCallerOwnedTransaction() {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        FeedRecordWriter writer = new FeedRecordWriter(jdbc, new DefaultResourceLoader());

        assertThrows(IllegalStateException.class, () -> writer.write(input(MAPPER.createObjectNode())));
        verifyNoInteractions(jdbc);
    }

    @Test
    void rejectsUnrepresentableAcceptedNameBeforeDatabaseAccess() {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        FeedRecordWriter writer = new FeedRecordWriter(jdbc, new DefaultResourceLoader());
        ObjectNode record = MAPPER.createObjectNode();
        record.putObject("mandatory").put("ownerName", "N".repeat(201));
        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            IllegalArgumentException exception = assertThrows(IllegalArgumentException.class,
                    () -> writer.write(input(record)));
            assertTrue(exception.getMessage().contains("ownerName"));
            verifyNoInteractions(jdbc);
        } finally {
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
    }

    @Test
    void archiveFailureStopsBeforeDatabaseAccess() throws Exception {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        ArchiveWriter archiveWriter = mock(ArchiveWriter.class);
        FeedRecordWriter writer = new FeedRecordWriter(jdbc, new DefaultResourceLoader(), archiveWriter);
        ObjectNode header = MAPPER.createObjectNode();
        header.put("messageId", "MSG-1");
        header.put("businessDate", "2026-11-02");
        FeedRecordInput input = new FeedRecordInput(header, MAPPER.createObjectNode(), 0, 1,
                true, true, null, OffsetDateTime.now(ZoneOffset.UTC), "sentinel.feed.sign", 0, 1L,
                "archive/placeholder.json", "raw".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        when(archiveWriter.archive(any(), any(LocalDate.class), any(), any(Integer.class), any()))
                .thenThrow(new IOException("archive unavailable"));
        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            IllegalStateException exception = assertThrows(IllegalStateException.class, () -> writer.write(input));
            assertTrue(exception.getMessage().contains("MSG-1"));
            verify(archiveWriter).archive(any(), any(LocalDate.class), any(), any(Integer.class), any());
            verifyNoInteractions(jdbc);
        } finally {
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
    }

    @ParameterizedTest
    @CsvSource({"PostgreSQL, UID", "Oracle, \"UID\""})
    @SuppressWarnings({"rawtypes", "unchecked"})
    void personLookupUsesDatabaseSpecificUidIdentifier(String product, String uidColumn) throws Exception {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        Connection connection = mock(Connection.class);
        DatabaseMetaData metadata = mock(DatabaseMetaData.class);
        PreparedStatement statement = mock(PreparedStatement.class);
        ResultSet results = mock(ResultSet.class);
        String sql = "SELECT PERSON_KEY FROM DIM_PERSON WHERE " + uidColumn + " = ?";
        when(connection.getMetaData()).thenReturn(metadata);
        when(metadata.getDatabaseProductName()).thenReturn(product);
        when(connection.prepareStatement(sql)).thenReturn(statement);
        when(statement.executeQuery()).thenReturn(results);
        when(results.next()).thenReturn(true);
        when(results.getLong(1)).thenReturn(123L);
        when(jdbc.execute(any(ConnectionCallback.class))).thenAnswer(invocation -> {
            ConnectionCallback<?> callback = invocation.getArgument(0);
            return callback.doInConnection(connection);
        });
        FeedRecordWriter writer = new FeedRecordWriter(jdbc, new DefaultResourceLoader());

        Long personKey = ReflectionTestUtils.invokeMethod(writer, "personKey", "u12345");
        assertEquals(Long.valueOf(123L), personKey);
        verify(statement).setString(1, "u12345");
        verify(results).close();
        verify(statement).close();
    }

    private static FeedRecordInput input(ObjectNode record) {
        return new FeedRecordInput(MAPPER.createObjectNode(), record, 0, 1, true, true, null,
                OffsetDateTime.now(ZoneOffset.UTC), "sentinel.feed.test", 0, 1L, "archive/test.json");
    }
}