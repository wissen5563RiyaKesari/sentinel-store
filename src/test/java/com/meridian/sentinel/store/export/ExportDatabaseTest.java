package com.meridian.sentinel.store.export;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.Timestamp;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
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
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

@EnabledIfEnvironmentVariable(named = "SENTINEL_STORE_TEST_URL", matches = ".+")
class ExportDatabaseTest {
    private static JdbcTemplate jdbc;
    private static ExportRepository exports;

    @BeforeAll
    static void migrateAndSeed() throws Exception {
        DriverManagerDataSource dataSource = new DriverManagerDataSource(System.getenv("SENTINEL_STORE_TEST_URL"),
                System.getenv("SENTINEL_STORE_TEST_USERNAME"), System.getenv("SENTINEL_STORE_TEST_PASSWORD"));
        jdbc = new JdbcTemplate(dataSource);
        exports = new ExportRepository(jdbc);

        if (System.getenv("SENTINEL_STORE_TEST_URL").startsWith("jdbc:postgresql:")) {
            jdbc.execute("CREATE SCHEMA IF NOT EXISTS sentinel_dual");
            try (Connection connection = dataSource.getConnection()) {
                Database primary = DatabaseFactory.getInstance()
                        .findCorrectDatabaseImplementation(new JdbcConnection(connection));
                primary.setDefaultSchemaName("public");
                Liquibase primaryLiquibase = new Liquibase("db/changelog/db.changelog-master.xml",
                        new ClassLoaderResourceAccessor(), primary);
                primaryLiquibase.update(new Contexts(), new LabelExpression());

                Integer dualHistoryTables = jdbc.queryForObject("SELECT COUNT(*) FROM information_schema.tables "
                        + "WHERE table_schema = 'sentinel_dual' AND table_name = 'databasechangelog'", Integer.class);
                if (dualHistoryTables == null || dualHistoryTables == 0) {
                    Database dual = DatabaseFactory.getInstance()
                            .findCorrectDatabaseImplementation(new JdbcConnection(connection));
                    dual.setDefaultSchemaName("sentinel_dual");
                    dual.setLiquibaseSchemaName("sentinel_dual");
                    Liquibase dualLiquibase = new Liquibase("db/changelog/db.changelog-master.xml",
                            new ClassLoaderResourceAccessor(), dual);
                    dualLiquibase.update(new Contexts(), new LabelExpression());
                }
            }
        } else {
            try (Connection connection = dataSource.getConnection()) {
                Database database = DatabaseFactory.getInstance()
                        .findCorrectDatabaseImplementation(new JdbcConnection(connection));
                Liquibase liquibase = new Liquibase("db/changelog/db.changelog-master.xml",
                        new ClassLoaderResourceAccessor(), database);
                liquibase.update(new Contexts(), new LabelExpression());
            }
        }

        Timestamp now = Timestamp.from(OffsetDateTime.now(ZoneOffset.UTC).toInstant());
        String id = "P5-" + UUID.randomUUID();
        jdbc.update("INSERT INTO OUTCOME_LOG (MESSAGE_ID, RECORD_INDEX, EVENT_KEY, OUTCOME, REASON_CODE, CREATED_TS) "
                + "VALUES (?, ?, ?, ?, ?, ?)", id, 0, "P5-EVENT", "ACCEPTED_CREATE", "", now);
        jdbc.update("INSERT INTO OUTCOME_LOG (MESSAGE_ID, RECORD_INDEX, EVENT_KEY, OUTCOME, REASON_CODE, CREATED_TS) "
                + "VALUES (?, NULL, NULL, ?, ?, ?)", id, "REJECT_ENVELOPE", "ENV_INVALID", now);
        if (System.getenv("SENTINEL_STORE_TEST_URL").startsWith("jdbc:postgresql:")) {
            jdbc.update("INSERT INTO CONTROL_EVENT (EVENT_KEY, MODEL_CODE, WORKFLOW_CODE, STATUS, OWNER_UID, "
                    + "VERSION_NO, LAST_MODIFIED, IS_CLOSED, IS_TECHNICAL) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) "
                    + "ON CONFLICT (EVENT_KEY) DO UPDATE SET MODEL_CODE = EXCLUDED.MODEL_CODE, "
                    + "WORKFLOW_CODE = EXCLUDED.WORKFLOW_CODE, STATUS = EXCLUDED.STATUS, OWNER_UID = EXCLUDED.OWNER_UID, "
                    + "VERSION_NO = EXCLUDED.VERSION_NO, LAST_MODIFIED = EXCLUDED.LAST_MODIFIED, "
                    + "IS_CLOSED = EXCLUDED.IS_CLOSED, IS_TECHNICAL = EXCLUDED.IS_TECHNICAL",
                    "P5-EVENT", "M-BREACH", "MANDATE_BREACH", "CLOSED", "u12345", 2, now, true, false);
        } else {
            jdbc.execute("MERGE INTO CONTROL_EVENT target USING (SELECT 'P5-EVENT' AS EVENT_KEY, "
                    + "'M-BREACH' AS MODEL_CODE, 'MANDATE_BREACH' AS WORKFLOW_CODE, 'CLOSED' AS STATUS, "
                    + "'u12345' AS OWNER_UID, 2 AS VERSION_NO, SYSTIMESTAMP AS LAST_MODIFIED, "
                    + "true AS IS_CLOSED, false AS IS_TECHNICAL FROM DUAL) source "
                    + "ON (target.EVENT_KEY = source.EVENT_KEY) WHEN MATCHED THEN UPDATE SET "
                    + "target.STATUS = source.STATUS, target.VERSION_NO = source.VERSION_NO, "
                    + "target.LAST_MODIFIED = source.LAST_MODIFIED, target.IS_CLOSED = true, target.IS_TECHNICAL = false "
                    + "WHEN NOT MATCHED THEN INSERT (EVENT_KEY, MODEL_CODE, WORKFLOW_CODE, STATUS, OWNER_UID, "
                    + "VERSION_NO, LAST_MODIFIED, IS_CLOSED, IS_TECHNICAL) "
                    + "VALUES (source.EVENT_KEY, source.MODEL_CODE, source.WORKFLOW_CODE, source.STATUS, "
                    + "source.OWNER_UID, source.VERSION_NO, source.LAST_MODIFIED, true, false)");
        }
        String caseId = UUID.randomUUID().toString();
        jdbc.update("INSERT INTO HOSPITAL_CASE (CASE_ID, MESSAGE_ID, RECORD_INDEX, EVENT_KEY, FAILURE_CLASS, "
                + "REASON_CODE, SOURCE_SYSTEM, WORKFLOW_CODE, CASE_STATE, WAITING_REFERENCE, REPLAY_OUTCOME, CREATED_TS) "
                + "VALUES (?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, NULL, ?)", caseId, "P5-ENVELOPE", "P5-EVENT",
                "VALIDATION", "ENV_INVALID", "WATCHTOWER", "COMMS_ALERT", "NEW", false, now);
    }

    @Test
    void exportsWholeMessageAndClosedStateExactly() throws Exception {
        Path outcome = Path.of("target", "phase5-outcome.csv");
        Path state = Path.of("target", "phase5-state.csv");
        Path hospital = Path.of("target", "phase5-hospital.csv");

        boolean postgres = System.getenv("SENTINEL_STORE_TEST_URL").startsWith("jdbc:postgresql:");
        String exportSchema = postgres ? "public" : "sentinel";
        exports.export(exportSchema, ExportRepository.ExportView.OUTCOME, outcome);
        exports.export(exportSchema, ExportRepository.ExportView.STATE, state);
        exports.export(exportSchema, ExportRepository.ExportView.HOSPITAL, hospital);

        String outcomeCsv = Files.readString(outcome, StandardCharsets.UTF_8);
        assertTrue(outcomeCsv.startsWith("messageId,recordIndex,eventKey,outcome,reasonCode,createdTs\r\n"));
        assertTrue(outcomeCsv.contains("REJECT_ENVELOPE"));
        assertTrue(outcomeCsv.contains("*,"));
        assertFalse(outcomeCsv.contains("null"));

        String stateCsv = Files.readString(state, StandardCharsets.UTF_8);
        assertTrue(stateCsv.startsWith("eventKey,workflowCode,status,closed,versions,lastModified\r\n"));
        assertTrue(stateCsv.contains("P5-EVENT,MANDATE_BREACH,CLOSED,True,2,"));

        String hospitalCsv = Files.readString(hospital, StandardCharsets.UTF_8);
        assertTrue(hospitalCsv.startsWith("messageId,recordIndex,eventKey,failureClass,reasonCode,caseState,replayOutcome\r\n"));
        assertTrue(hospitalCsv.contains("P5-ENVELOPE,*,P5-EVENT,VALIDATION,ENV_INVALID,NEW,"));
    }

    @Test
    void dualSchemaCanBePopulatedWithoutChangingPrimaryExport() throws Exception {
        if (!System.getenv("SENTINEL_STORE_TEST_URL").startsWith("jdbc:postgresql:")) {
            return;
        }
        int publicBefore = jdbc.queryForObject("SELECT COUNT(*) FROM public.OUTCOME_LOG", Integer.class);
        jdbc.execute("INSERT INTO sentinel_dual.OUTCOME_LOG (MESSAGE_ID, RECORD_INDEX, OUTCOME, CREATED_TS) "
                + "SELECT 'DUAL-P5', NULL, 'REJECT_ENVELOPE', CURRENT_TIMESTAMP "
                + "WHERE NOT EXISTS (SELECT 1 FROM sentinel_dual.OUTCOME_LOG WHERE MESSAGE_ID = 'DUAL-P5')");

        assertEquals(publicBefore, jdbc.queryForObject("SELECT COUNT(*) FROM public.OUTCOME_LOG", Integer.class));
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM sentinel_dual.OUTCOME_LOG WHERE MESSAGE_ID = 'DUAL-P5'", Integer.class));

        Path dualOutput = Path.of("target", "phase5-dual.csv");
        exports.export("sentinel_dual", ExportRepository.ExportView.OUTCOME, dualOutput);
        String dualCsv = Files.readString(dualOutput, StandardCharsets.UTF_8);
        assertTrue(dualCsv.contains("DUAL-P5,*,,REJECT_ENVELOPE,"));
    }
}
