package com.meridian.sentinel.store.directory;

import java.io.IOException;
import java.io.InputStreamReader;
import java.io.Reader;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.core.io.Resource;
import org.springframework.core.io.ResourceLoader;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class DirectoryCsvLoader {
    private static final Logger LOGGER = LoggerFactory.getLogger(DirectoryCsvLoader.class);
    private static final Set<String> REQUIRED_HEADERS = Set.of("uid", "name", "desk", "region", "active");
    private static final Set<String> VALID_REGIONS = Set.of("EMEA", "AMER", "APAC");
    private static final int UID_MAX_LENGTH = 20;
    private static final int NAME_MAX_LENGTH = 200;
    private static final int DESK_MAX_LENGTH = 100;
    private static final int REGION_MAX_LENGTH = 16;

    private final JdbcTemplate jdbcTemplate;
    private final ResourceLoader resourceLoader;
    private final int batchSize;
    private final int oracleUniqueConflictRetries;

    public DirectoryCsvLoader(
            JdbcTemplate jdbcTemplate,
            ResourceLoader resourceLoader,
            @Value("${sentinel.store.directory.batch-size:250}") int batchSize,
            @Value("${sentinel.store.directory.oracle-unique-conflict-retries:2}") int oracleUniqueConflictRetries) {
        if (batchSize < 1) {
            throw new IllegalArgumentException("Directory import batch size must be at least 1.");
        }
        if (oracleUniqueConflictRetries < 0) {
            throw new IllegalArgumentException("Oracle unique-conflict retries must not be negative.");
        }
        this.jdbcTemplate = jdbcTemplate;
        this.resourceLoader = resourceLoader;
        this.batchSize = batchSize;
        this.oracleUniqueConflictRetries = oracleUniqueConflictRetries;
    }

    @Transactional(rollbackFor = Exception.class)
    public int load(Resource csvResource) {
        String source = csvResource.getFilename() == null ? csvResource.getDescription() : csvResource.getFilename();
        List<DirectoryPerson> batch = new ArrayList<>(batchSize);
        int processedRows = 0;
        try {
            DatabaseDialect dialect = resolveDatabaseDialect();
            String upsertSql = loadUpsertSql(dialect);
            LOGGER.info("Starting directory import source={} batchSize={}", source, batchSize);
            CSVFormat format = CSVFormat.DEFAULT.builder()
                    .setHeader()
                    .setSkipHeaderRecord(true)
                    .setTrim(true)
                    .get();
            try (Reader reader = new InputStreamReader(csvResource.getInputStream(), StandardCharsets.UTF_8);
                    CSVParser parser = CSVParser.parse(reader, format)) {
                validateHeaders(parser.getHeaderMap(), source);
                for (CSVRecord row : parser) {
                    if (!row.isConsistent()) {
                        throw invalid(source, row.getRecordNumber(), "columns",
                                "record has a different number of values than the CSV header");
                    }
                    batch.add(toPerson(row, source));
                    if (batch.size() == batchSize) {
                        upsertBatch(dialect, upsertSql, batch, source);
                        processedRows += batch.size();
                        logProgress(source, processedRows, batch.size());
                        batch.clear();
                    }
                }
                if (!batch.isEmpty()) {
                    int batchRows = batch.size();
                    upsertBatch(dialect, upsertSql, batch, source);
                    processedRows += batchRows;
                    logProgress(source, processedRows, batchRows);
                }
            }
            LOGGER.info("Completed directory import source={} rows={}", source, processedRows);
            return processedRows;
        } catch (DirectoryImportException exception) {
            LOGGER.error("Directory import failed source={} rowsProcessedBeforeFailure={}: {}",
                source, processedRows, exception.getMessage(), exception);
            throw exception;
        } catch (IllegalArgumentException exception) {
            DirectoryImportException failure = new DirectoryImportException(
                "Malformed directory CSV " + source + " near data record " + processedRows + ".", exception);
            LOGGER.error("{}", failure.getMessage(), exception);
            throw failure;
        } catch (IOException | UncheckedIOException exception) {
            DirectoryImportException failure = new DirectoryImportException(
                    "Unable to read directory CSV " + source + " after " + processedRows + " rows.", exception);
            LOGGER.error("{}", failure.getMessage(), exception);
            throw failure;
        } catch (RuntimeException exception) {
            LOGGER.error("Directory import failed source={} rowsProcessedBeforeFailure={}: {}",
                source, processedRows, exception.getMessage(), exception);
            throw exception;
        }
    }

    private void validateHeaders(Map<String, Integer> headers, String source) {
        if (headers == null) {
            throw invalid(source, 0, "header", "CSV header is missing");
        }
        Set<String> missing = new HashSet<>(REQUIRED_HEADERS);
        missing.removeAll(headers.keySet());
        if (!missing.isEmpty()) {
            throw invalid(source, 0, "header", "missing required columns " + missing);
        }
    }

    private DirectoryPerson toPerson(CSVRecord row, String source) {
        String uid = required(row, "uid", source);
        validateLength(uid, UID_MAX_LENGTH, row, "uid", source);
        if (!uid.matches("u[0-9]{5}")) {
            throw invalid(source, row.getRecordNumber(), "uid", "expected format u followed by five digits");
        }

        String name = required(row, "name", source);
        validateLength(name, NAME_MAX_LENGTH, row, "name", source);
        String desk = required(row, "desk", source);
        validateLength(desk, DESK_MAX_LENGTH, row, "desk", source);
        String region = required(row, "region", source);
        validateLength(region, REGION_MAX_LENGTH, row, "region", source);
        if (!VALID_REGIONS.contains(region)) {
            throw invalid(source, row.getRecordNumber(), "region", "expected one of " + VALID_REGIONS);
        }
        String activeValue = required(row, "active", source);
        boolean active;
        if (activeValue.equalsIgnoreCase("Y")) {
            active = true;
        } else if (activeValue.equalsIgnoreCase("N")) {
            active = false;
        } else {
            throw invalid(source, row.getRecordNumber(), "active", "expected Y or N");
        }
        return new DirectoryPerson(row.getRecordNumber(), uid, name, desk, region, active);
    }

    private String required(CSVRecord row, String column, String source) {
        String value = row.get(column).trim();
        if (value.isEmpty()) {
            throw invalid(source, row.getRecordNumber(), column, "value must not be empty");
        }
        return value;
    }

    private void validateLength(String value, int maximum, CSVRecord row, String field, String source) {
        int characters = value.codePointCount(0, value.length());
        int utf8Bytes = value.getBytes(StandardCharsets.UTF_8).length;
        if (characters > maximum || utf8Bytes > maximum) {
            throw invalid(source, row.getRecordNumber(), field,
                    "value length is " + characters + " characters and " + utf8Bytes
                            + " UTF-8 bytes; DIM_PERSON." + field.toUpperCase() + " allows at most "
                            + maximum + " characters/bytes");
        }
    }

    private DatabaseDialect resolveDatabaseDialect() {
        String productName = jdbcTemplate.execute((ConnectionCallback<String>) connection ->
                connection.getMetaData().getDatabaseProductName());
        if (productName == null) {
            throw new IllegalStateException("Could not determine database product for directory upsert.");
        }
        if (productName.toLowerCase(Locale.ROOT).contains("postgresql")) {
            return DatabaseDialect.POSTGRESQL;
        }
        if (productName.toLowerCase(Locale.ROOT).contains("oracle")) {
            return DatabaseDialect.ORACLE;
        }
        throw new IllegalStateException("Unsupported database for directory upsert: " + productName);
    }

    private String loadUpsertSql(DatabaseDialect dialect) {
        Resource sqlResource = resourceLoader.getResource("classpath:sql/directory/upsert-" + dialect.fileName);
        if (!sqlResource.exists()) {
            throw new DirectoryImportException("Missing directory upsert SQL resource: " + dialect.fileName);
        }
        try (var input = sqlResource.getInputStream()) {
            return new String(input.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException exception) {
            throw new DirectoryImportException("Unable to read directory upsert SQL resource: "
                    + dialect.fileName, exception);
        }
    }

    private void upsertBatch(DatabaseDialect dialect, String sql, List<DirectoryPerson> people, String source) {
        DirectoryPerson first = people.get(0);
        DirectoryPerson last = people.get(people.size() - 1);
        int retry = 0;
        while (true) {
            try {
                jdbcTemplate.batchUpdate(sql, new BatchPreparedStatementSetter() {
                    @Override
                    public void setValues(PreparedStatement statement, int index) throws SQLException {
                        DirectoryPerson person = people.get(index);
                        statement.setString(1, person.uid());
                        statement.setString(2, person.name());
                        statement.setString(3, person.desk());
                        statement.setString(4, person.region());
                        statement.setBoolean(5, person.active());
                    }

                    @Override
                    public int getBatchSize() {
                        return people.size();
                    }
                });
                return;
            } catch (DataAccessException exception) {
                if (dialect == DatabaseDialect.ORACLE
                        && retry < oracleUniqueConflictRetries
                        && isOracleUniqueConstraintViolation(exception)) {
                    retry++;
                    LOGGER.warn("Retrying Oracle directory batch after concurrent UID conflict source={} "
                            + "records={}-{} attempt={}", source, first.recordNumber(), last.recordNumber(), retry);
                    continue;
                }
                throw new DirectoryImportException("Failed to upsert directory CSV " + source + " records "
                        + first.recordNumber() + "-" + last.recordNumber() + " after " + retry
                        + " Oracle unique-conflict retries.", exception);
            }
        }
    }

    private boolean isOracleUniqueConstraintViolation(Throwable exception) {
        for (Throwable cause = exception; cause != null; cause = cause.getCause()) {
            if (cause instanceof SQLException sqlException
                    && sqlException.getErrorCode() == 1
                    && "23000".equals(sqlException.getSQLState())) {
                return true;
            }
        }
        return false;
    }

    private void logProgress(String source, int processedRows, int batchRows) {
        LOGGER.info("Directory import progress source={} rowsProcessed={} rowsInBatch={}",
                source, processedRows, batchRows);
    }

    private DirectoryImportException invalid(String source, long recordNumber, String field, String reason) {
        String message = "Invalid directory CSV " + source + " record " + recordNumber
                + " field '" + field + "': " + reason + ".";
        return new DirectoryImportException(message);
    }

    private enum DatabaseDialect {
        ORACLE("oracle.sql"),
        POSTGRESQL("postgresql.sql");

        private final String fileName;

        DatabaseDialect(String fileName) {
            this.fileName = fileName;
        }
    }

    private record DirectoryPerson(long recordNumber, String uid, String name, String desk, String region, boolean active) {
    }

    public static class DirectoryImportException extends IllegalArgumentException {
        public DirectoryImportException(String message) {
            super(message);
        }

        public DirectoryImportException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}