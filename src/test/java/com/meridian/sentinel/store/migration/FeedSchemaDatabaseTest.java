package com.meridian.sentinel.store.migration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.Types;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;

import liquibase.Contexts;
import liquibase.LabelExpression;
import liquibase.Liquibase;
import liquibase.database.Database;
import liquibase.database.DatabaseFactory;
import liquibase.database.jvm.JdbcConnection;
import liquibase.resource.ClassLoaderResourceAccessor;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

@EnabledIfEnvironmentVariable(named = "SENTINEL_STORE_TEST_URL", matches = ".+")
class FeedSchemaDatabaseTest {
    private static DriverManagerDataSource dataSource;
    private static JdbcTemplate jdbc;

    @BeforeAll
    static void migrateTwice() throws Exception {
        dataSource = new DriverManagerDataSource(System.getenv("SENTINEL_STORE_TEST_URL"),
                System.getenv("SENTINEL_STORE_TEST_USERNAME"), System.getenv("SENTINEL_STORE_TEST_PASSWORD"));
        jdbc = new JdbcTemplate(dataSource);
        for (int attempt = 0; attempt < 2; attempt++) {
            try (Connection connection = dataSource.getConnection()) {
                Database database = DatabaseFactory.getInstance()
                        .findCorrectDatabaseImplementation(new JdbcConnection(connection));
                Liquibase liquibase = new Liquibase("db/changelog/db.changelog-master.xml",
                        new ClassLoaderResourceAccessor(), database);
                liquibase.update(new Contexts(), new LabelExpression());
            }
        }
    }

    @Test
    void migrationIsIdempotentAndFactIdentityIsUnique() {
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM DATABASECHANGELOG WHERE ID = ?",
                Integer.class, "003-feed-record"));
        String insert = "INSERT INTO FACT_FEED_RECORD "
                + "(MESSAGE_ID, RECORD_INDEX, VERSION_NO, IS_LATEST, VALIDATION_FLAG, RECEIVED_TS) "
                + "VALUES (?, ?, ?, ?, ?, ?)";
        OffsetDateTime received = OffsetDateTime.now(ZoneOffset.UTC);
        String messageId = "PHASE2-SCHEMA-" + UUID.randomUUID();
        assertEquals(1, jdbc.update(insert, messageId, 0, 1, true, true, received));
        assertThrows(DataIntegrityViolationException.class,
            () -> jdbc.update(insert, messageId, 0, 1, true, true, received));
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM FACT_FEED_RECORD WHERE MESSAGE_ID = ?",
            Integer.class, messageId));
    }

    @Test
    void factIndexesAndNoLobColumnsExist() throws Exception {
        try (Connection connection = dataSource.getConnection()) {
            DatabaseMetaData metadata = connection.getMetaData();
            boolean postgres = metadata.getDatabaseProductName().toLowerCase().contains("postgresql");
            String tableName = postgres ? "fact_feed_record" : "FACT_FEED_RECORD";
            Set<String> indexes = new HashSet<>();
            try (ResultSet rows = metadata.getIndexInfo(connection.getCatalog(), connection.getSchema(), tableName, false, false)) {
                while (rows.next()) {
                    String index = rows.getString("INDEX_NAME");
                    if (index != null) {
                        indexes.add(index.toUpperCase());
                    }
                }
            }
            assertTrue(indexes.containsAll(Set.of("IX_FACT_EVENT_LATEST", "IX_FACT_WORKFLOW_DATE", "IX_FACT_VALID_RECEIVED")));
            for (String table : Set.of("FACT_FEED_RECORD", "DTL_SIGN", "DTL_ALERT", "DTL_BREACH",
                    "CHILD_ALERT_SUBJECT", "CHILD_BREACH_LIMIT", "FACT_EXTRA_FIELD")) {
                String actualName = postgres ? table.toLowerCase() : table;
                try (ResultSet columns = metadata.getColumns(connection.getCatalog(), connection.getSchema(), actualName, null)) {
                    int count = 0;
                    while (columns.next()) {
                        count++;
                        int type = columns.getInt("DATA_TYPE");
                        assertFalse(type == Types.CLOB || type == Types.BLOB || type == Types.NCLOB,
                                table + "." + columns.getString("COLUMN_NAME"));
                    }
                    assertTrue(count > 0, "Missing table: " + table);
                }
            }
        }
    }
}