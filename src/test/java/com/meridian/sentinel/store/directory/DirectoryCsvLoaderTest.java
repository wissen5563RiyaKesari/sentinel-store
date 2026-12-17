package com.meridian.sentinel.store.directory;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.core.io.DefaultResourceLoader;
import org.springframework.core.io.FileSystemResource;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;

class DirectoryCsvLoaderTest {
    @Test
    void streamsInitialFixtureThroughBoundedPostgresBatches() throws Exception {
        JdbcTemplate jdbcTemplate = mockJdbcTemplate("PostgreSQL");
        List<Integer> batchSizes = stubSuccessfulBatches(jdbcTemplate);
        DirectoryCsvLoader loader = loader(jdbcTemplate, 128, 2);
        FileSystemResource fixture = new FileSystemResource("data/reference/directory_users.csv");

        assertEquals(400, loader.load(fixture));
        assertEquals(400, loader.load(fixture));

        assertEquals(List.of(128, 128, 128, 16, 128, 128, 128, 16), batchSizes);
        ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
        verify(jdbcTemplate, times(8)).batchUpdate(sql.capture(), any(BatchPreparedStatementSetter.class));
        assertTrue(sql.getAllValues().stream().allMatch(statement -> statement.contains("ON CONFLICT (UID) DO UPDATE")));
        verify(jdbcTemplate, never()).update(any(String.class), any(Object[].class));
    }

    @Test
    void streamsLateUsersThroughBoundedBatches() throws Exception {
        JdbcTemplate jdbcTemplate = mockJdbcTemplate("PostgreSQL");
        List<Integer> batchSizes = stubSuccessfulBatches(jdbcTemplate);
        DirectoryCsvLoader loader = loader(jdbcTemplate, 5, 2);
        FileSystemResource fixture = new FileSystemResource("data/reference/directory_users_late.csv");

        assertEquals(8, loader.load(fixture));
        assertEquals(8, loader.load(fixture));

        assertEquals(List.of(5, 3, 5, 3), batchSizes);
    }

    @Test
    void selectsOracleMergeAndRetriesUniqueKeyRace() throws Exception {
        JdbcTemplate jdbcTemplate = mockJdbcTemplate("Oracle");
        AtomicInteger calls = new AtomicInteger();
        when(jdbcTemplate.batchUpdate(any(String.class), any(BatchPreparedStatementSetter.class)))
                .thenAnswer(invocation -> {
                    if (calls.getAndIncrement() == 0) {
                        throw new DataIntegrityViolationException("unique key race",
                                new SQLException("ORA-00001", "23000", 1));
                    }
                    BatchPreparedStatementSetter setter = invocation.getArgument(1);
                    return new int[setter.getBatchSize()];
                });
        DirectoryCsvLoader loader = loader(jdbcTemplate, 10, 2);

        assertEquals(1, loader.load(validCsv("u12345,Test User,RATES,EMEA,Y\n")));

        ArgumentCaptor<String> sql = ArgumentCaptor.forClass(String.class);
        verify(jdbcTemplate, times(2)).batchUpdate(sql.capture(), any(BatchPreparedStatementSetter.class));
        assertTrue(sql.getAllValues().stream().allMatch(statement -> statement.startsWith("MERGE INTO DIM_PERSON")));
        verify(jdbcTemplate, never()).update(any(String.class), any(Object[].class));
    }

    @Test
    void reportsDatabaseBatchFailureWithSourceAndRecordRange() throws Exception {
        JdbcTemplate jdbcTemplate = mockJdbcTemplate("PostgreSQL");
        when(jdbcTemplate.batchUpdate(any(String.class), any(BatchPreparedStatementSetter.class)))
                .thenThrow(new DataIntegrityViolationException("database rejected row"));
        DirectoryCsvLoader loader = loader(jdbcTemplate, 10, 2);

        DirectoryCsvLoader.DirectoryImportException exception = assertThrows(
                DirectoryCsvLoader.DirectoryImportException.class,
                () -> loader.load(validCsv("u12345,Test User,RATES,EMEA,Y\n")));

        assertTrue(exception.getMessage().contains("directory.csv records 1-1"));
        assertTrue(exception.getCause() instanceof DataIntegrityViolationException);
    }

    @Test
    void rejectsMissingRequiredHeaderBeforeBatching() throws Exception {
        JdbcTemplate jdbcTemplate = mockJdbcTemplate("PostgreSQL");
        DirectoryCsvLoader loader = loader(jdbcTemplate, 10, 2);
        ByteArrayResource fixture = new ByteArrayResource(("uid,name,desk,active\n"
                + "u12345,Test User,RATES,Y\n").getBytes(StandardCharsets.UTF_8));

        DirectoryCsvLoader.DirectoryImportException exception = assertThrows(
                DirectoryCsvLoader.DirectoryImportException.class, () -> loader.load(fixture));

        assertTrue(exception.getMessage().contains("header"));
        verify(jdbcTemplate, never()).batchUpdate(any(String.class), any(BatchPreparedStatementSetter.class));
    }

    @ParameterizedTest
    @MethodSource("invalidRows")
    void rejectsInvalidValuesWithFieldAndRecordContext(String csvRow, String field) throws Exception {
        JdbcTemplate jdbcTemplate = mockJdbcTemplate("PostgreSQL");
        DirectoryCsvLoader loader = loader(jdbcTemplate, 10, 2);

        DirectoryCsvLoader.DirectoryImportException exception = assertThrows(
                DirectoryCsvLoader.DirectoryImportException.class, () -> loader.load(validCsv(csvRow)));

        assertTrue(exception.getMessage().contains("directory.csv record 1"));
        assertTrue(exception.getMessage().contains("field '" + field + "'"));
        verify(jdbcTemplate, never()).batchUpdate(any(String.class), any(BatchPreparedStatementSetter.class));
    }

    @Test
    void rejectsRaggedCsvRecordBeforeBatching() throws Exception {
        JdbcTemplate jdbcTemplate = mockJdbcTemplate("PostgreSQL");
        DirectoryCsvLoader loader = loader(jdbcTemplate, 10, 2);

        DirectoryCsvLoader.DirectoryImportException exception = assertThrows(
                DirectoryCsvLoader.DirectoryImportException.class,
                () -> loader.load(validCsv("u12345,Test User,RATES,EMEA\n")));

        assertTrue(exception.getMessage().contains("field 'columns'"));
        verify(jdbcTemplate, never()).batchUpdate(any(String.class), any(BatchPreparedStatementSetter.class));
    }

    @Test
    void closesCsvInputStreamAfterImport() throws Exception {
        JdbcTemplate jdbcTemplate = mockJdbcTemplate("PostgreSQL");
        stubSuccessfulBatches(jdbcTemplate);
        AtomicBoolean closed = new AtomicBoolean();
        byte[] bytes = "uid,name,desk,region,active\nu12345,Test User,RATES,EMEA,Y\n"
                .getBytes(StandardCharsets.UTF_8);
        ByteArrayResource fixture = new ByteArrayResource(bytes) {
            @Override
            public ByteArrayInputStream getInputStream() {
                return new ByteArrayInputStream(bytes) {
                    @Override
                    public void close() throws IOException {
                        closed.set(true);
                        super.close();
                    }
                };
            }
        };

        assertEquals(1, loader(jdbcTemplate, 10, 2).load(fixture));
        assertTrue(closed.get());
    }

    @Test
    void acceptsNameAndDeskAtColumnLimits() throws Exception {
        JdbcTemplate jdbcTemplate = mockJdbcTemplate("PostgreSQL");
        stubSuccessfulBatches(jdbcTemplate);
        String row = "u12345," + "N".repeat(200) + "," + "D".repeat(100) + ",EMEA,Y\n";

        assertEquals(1, loader(jdbcTemplate, 10, 2).load(validCsv(row)));
    }

    private static Stream<Arguments> invalidRows() {
        String multibyteName = "\u00e9".repeat(101);
        return Stream.of(
                Arguments.of("bad-uid,Test User,RATES,EMEA,Y\n", "uid"),
                Arguments.of("u12345," + "N".repeat(201) + ",RATES,EMEA,Y\n", "name"),
                Arguments.of("u12345," + multibyteName + ",RATES,EMEA,Y\n", "name"),
                Arguments.of("u12345,Test User," + "D".repeat(101) + ",EMEA,Y\n", "desk"),
                Arguments.of("u12345,Test User,RATES,EMEA_TOO_LONG_REGION,Y\n", "region"),
                Arguments.of("u12345,Test User,RATES,XYZ,Y\n", "region"),
                Arguments.of("u12345,Test User,RATES,EMEA,yes\n", "active"),
                Arguments.of("u12345,,RATES,EMEA,Y\n", "name"));
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private static JdbcTemplate mockJdbcTemplate(String databaseProduct) throws SQLException {
        JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
        Connection connection = mock(Connection.class);
        DatabaseMetaData metadata = mock(DatabaseMetaData.class);
        when(connection.getMetaData()).thenReturn(metadata);
        when(metadata.getDatabaseProductName()).thenReturn(databaseProduct);
        when(jdbcTemplate.execute(any(ConnectionCallback.class))).thenAnswer(invocation -> {
            ConnectionCallback<?> callback = invocation.getArgument(0);
            return callback.doInConnection(connection);
        });
        return jdbcTemplate;
    }

    private static List<Integer> stubSuccessfulBatches(JdbcTemplate jdbcTemplate) {
        List<Integer> sizes = new ArrayList<>();
        when(jdbcTemplate.batchUpdate(any(String.class), any(BatchPreparedStatementSetter.class)))
                .thenAnswer(invocation -> {
                    BatchPreparedStatementSetter setter = invocation.getArgument(1);
                    sizes.add(setter.getBatchSize());
                    PreparedStatement statement = mock(PreparedStatement.class);
                    for (int index = 0; index < setter.getBatchSize(); index++) {
                        setter.setValues(statement, index);
                    }
                    return new int[setter.getBatchSize()];
                });
        return sizes;
    }

    private static DirectoryCsvLoader loader(JdbcTemplate jdbcTemplate, int batchSize, int retries) {
        return new DirectoryCsvLoader(jdbcTemplate, new DefaultResourceLoader(), batchSize, retries);
    }

    private static ByteArrayResource validCsv(String row) {
        return new ByteArrayResource(("uid,name,desk,region,active\n" + row).getBytes(StandardCharsets.UTF_8)) {
            @Override
            public String getFilename() {
                return "directory.csv";
            }
        };
    }
}