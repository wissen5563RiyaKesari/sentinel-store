package com.meridian.sentinel.store.report;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.Date;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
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
import org.springframework.core.io.DefaultResourceLoader;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

@EnabledIfEnvironmentVariable(named = "SENTINEL_STORE_TEST_URL", matches = ".+")
class ReportDatabaseTest {
    private static JdbcTemplate jdbc;
    private static ReportRepository reports;

    @BeforeAll
    static void migrateAndSeed() throws Exception {
        DriverManagerDataSource dataSource = new DriverManagerDataSource(System.getenv("SENTINEL_STORE_TEST_URL"),
                System.getenv("SENTINEL_STORE_TEST_USERNAME"), System.getenv("SENTINEL_STORE_TEST_PASSWORD"));
        jdbc = new JdbcTemplate(dataSource);
        reports = new ReportRepository(jdbc, new DefaultResourceLoader());

        try (Connection connection = dataSource.getConnection()) {
            Database database = DatabaseFactory.getInstance()
                    .findCorrectDatabaseImplementation(new JdbcConnection(connection));
            new Liquibase("db/changelog/db.changelog-master.xml", new ClassLoaderResourceAccessor(), database)
                    .update(new Contexts(), new LabelExpression());
        }

        seedDate("2026-11-02", 2026, 11, 2);
        seedDate("2026-11-03", 2026, 11, 3);

        seedPerson("u12345", "Ada Test", "RATES", "EMEA", true);
        seedPerson("u23456", "Bob Subject", "RATES", "EMEA", true);

        seedFact("Q1-MESSAGE", 0, "Q1-EVENT", 1, true, false, "SCHEMA_LENGTH:common.eventKey",
                "2026-11-02", "TRADE_AMEND", "TRADEFIX");
        seedFact("Q1-OTHER", 0, "Q1-OTHER-EVENT", 1, true, false, "RULE_SIGN_03",
                "2026-11-02", "TRADE_AMEND", "LEDGERONE");
        seedFact("Q1-DAY3", 0, "Q1-DAY3-EVENT", 1, true, false, "SCHEMA_MISSING:mandatory.ownerUid",
                "2026-11-03", "TRADE_AMEND", "TRADEFIX");

        seedFact("Q2-MESSAGE-1", 0, "Q2-EVENT", 1, false, true, null,
                "2026-11-02", "TRADE_AMEND", "TRADEFIX");
        seedFact("Q2-MESSAGE-2", 0, "Q2-EVENT", 2, true, true, null,
                "2026-11-02", "TRADE_AMEND", "TRADEFIX");

        seedSignControl("Q3-ABOVE", 1100000.00, "RATES", false);
        seedSignControl("Q3-BOUNDARY", 1000000.00, "RATES", false);
        seedSignControl("Q3-CLOSED", 1200000.00, "RATES", true);

        seedAlert("Q4-EVENT", "u23456", "u12345");
        seedBreach("Q5-ABOVE", "RATES", "B1", 1250001.00, 1000000.00);
        seedBreach("Q5-BOUNDARY", "EQUITY", "B2", 1250000.00, 1000000.00);

        OffsetDateTime now = OffsetDateTime.parse("2026-11-02T12:00:00Z");
        jdbc.update("INSERT INTO OUTCOME_LOG (MESSAGE_ID, RECORD_INDEX, EVENT_KEY, OUTCOME, REASON_CODE, SOURCE_SYSTEM, WORKFLOW_CODE, CREATED_TS) "
                + "VALUES (?, ?, ?, ?, ?, ?, ?, ?)", "Q6-A", 0, "Q3-ABOVE", "ACCEPTED_CREATE", null, "TRADEFIX", "TRADE_AMEND", now);
        jdbc.update("INSERT INTO OUTCOME_LOG (MESSAGE_ID, RECORD_INDEX, EVENT_KEY, OUTCOME, REASON_CODE, SOURCE_SYSTEM, WORKFLOW_CODE, CREATED_TS) "
                + "VALUES (?, ?, ?, ?, ?, ?, ?, ?)", "Q6-R", 0, "Q1-EVENT", "REJECT_VALIDATION", "SCHEMA_LENGTH:common.eventKey", "TRADEFIX", "TRADE_AMEND", now);
        jdbc.update("INSERT INTO OUTCOME_LOG (MESSAGE_ID, RECORD_INDEX, EVENT_KEY, OUTCOME, REASON_CODE, SOURCE_SYSTEM, WORKFLOW_CODE, CREATED_TS) "
                + "VALUES (?, ?, ?, ?, ?, ?, ?, ?)", "Q6-W", 0, "WT-999", "REFERENTIAL_WAIT", "UNKNOWN_UID:reviewerUid", "WATCHTOWER", "COMMS_ALERT", now);
        jdbc.update("INSERT INTO OUTCOME_LOG (MESSAGE_ID, RECORD_INDEX, EVENT_KEY, OUTCOME, REASON_CODE, SOURCE_SYSTEM, WORKFLOW_CODE, CREATED_TS) "
                + "VALUES (?, ?, ?, ?, ?, ?, ?, ?)", "Q6-A-LATE", 0, "Q4-EVENT", "ACCEPTED_CREATE", null, "WATCHTOWER", "COMMS_ALERT", now);

        jdbc.update("INSERT INTO HOSPITAL_CASE (CASE_ID, MESSAGE_ID, RECORD_INDEX, EVENT_KEY, FAILURE_CLASS, REASON_CODE, SOURCE_SYSTEM, WORKFLOW_CODE, CASE_STATE, WAITING_REFERENCE, RAW_FILE_PATH, CREATED_TS) "
                + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", UUID.randomUUID().toString(), "Q6-W", 0, "WT-999", "REFERENTIAL", "UNKNOWN_UID:reviewerUid", "WATCHTOWER", "COMMS_ALERT", "NEW", true, "archive/raw.json", now);
    }

    @Test
    void q1FiltersSourceDayAndRejectedState() {
        List<Map<String, Object>> rows = reports.rejectedBySourceAndDay(schema(), "TRADEFIX", LocalDate.of(2026, 11, 2));
        assertEquals(1, rows.size());
        assertEquals("SCHEMA_LENGTH:common.eventKey", rows.get(0).get("reason_code"));
        assertEquals(0, rows.stream().filter(row -> "LEDGERONE".equals(row.get("source_code"))).count());
    }

    @Test
    void q2ReturnsAllVersionsOldestFirst() {
        List<Map<String, Object>> rows = reports.eventVersions(schema(), "Q2-EVENT");
        assertEquals(2, rows.size());
        assertEquals(1, ((Number) rows.get(0).get("version_no")).intValue());
        assertEquals(2, ((Number) rows.get(1).get("version_no")).intValue());
    }

    @Test
    void q3StrictMillionBoundaryAndClosedGuard() {
        List<Map<String, Object>> rows = reports.openSignificantTrades(schema());
        assertTrue(rows.stream().anyMatch(row -> "Q3-ABOVE".equals(row.get("event_key"))));
        assertFalse(rows.stream().anyMatch(row -> "Q3-BOUNDARY".equals(row.get("event_key"))));
        assertFalse(rows.stream().anyMatch(row -> "Q3-CLOSED".equals(row.get("event_key"))));
    }

    @Test
    void q4AndQ5ReturnExactMatches() {
        List<Map<String, Object>> alerts = reports.alertsForSubject(schema(), "u23456");
        assertEquals(1, alerts.size());
        assertEquals("Q4-EVENT", alerts.get(0).get("event_key"));

        List<Map<String, Object>> breaches = reports.significantBreaches(schema());
        assertEquals(1, breaches.size());
        assertEquals("B1", breaches.get(0).get("book_code"));
        assertFalse(breaches.stream().anyMatch(row -> "B2".equals(row.get("book_code"))));
    }

    @Test
    void q6SeparatesReceivedAcceptedRejectedAndWaiting() {
        List<Map<String, Object>> rows = reports.dailySourceCounts(schema(), LocalDate.of(2026, 11, 2), LocalDate.of(2026, 11, 3));
        assertFalse(rows.isEmpty());
        Map<String, Object> tradefix = rows.stream().filter(row -> "TRADEFIX".equals(row.get("source_code")))
                .findFirst().orElseThrow();
        assertEquals(2, ((Number) tradefix.get("received_count")).intValue());
        assertEquals(1, ((Number) tradefix.get("accepted_count")).intValue());
        assertEquals(1, ((Number) tradefix.get("rejected_count")).intValue());
    }

    private static void seedDate(String date, int year, int month, int day) {
        Integer existing = jdbc.queryForObject("SELECT COUNT(*) FROM DIM_DATE WHERE CALENDAR_DATE = ?", Integer.class, Date.valueOf(date));
        if (existing != null && existing == 0) {
            jdbc.update("INSERT INTO DIM_DATE (CALENDAR_DATE, YEAR_NUMBER, MONTH_NUMBER, DAY_NUMBER) VALUES (?, ?, ?, ?)",
                    Date.valueOf(date), year, month, day);
        }
    }

    private static String schema() {
        return System.getenv("SENTINEL_STORE_TEST_URL").startsWith("jdbc:oracle:") ? "sentinel" : "public";
    }

    private static void seedPerson(String uid, String name, String desk, String region, boolean active) {
        String uidColumn = System.getenv("SENTINEL_STORE_TEST_URL").startsWith("jdbc:oracle:") ? "\"UID\"" : "UID";
        Integer existing = jdbc.queryForObject("SELECT COUNT(*) FROM DIM_PERSON WHERE " + uidColumn + " = ?", Integer.class, uid);
        if (existing != null && existing == 0) {
            jdbc.update("INSERT INTO DIM_PERSON (" + uidColumn + ", NAME, DESK, REGION, ACTIVE) VALUES (?, ?, ?, ?, ?)",
                    uid, name, desk, region, active);
        }
    }

    private static void seedFact(String messageId, int recordIndex, String eventKey, int version,
            boolean latest, boolean validation, String reason, String date, String workflow, String source) {
        Integer modelKey = jdbc.queryForObject("SELECT MODEL_KEY FROM DIM_MODEL WHERE MODEL_CODE = 'M-SIGN'", Integer.class);
        Integer workflowKey = jdbc.queryForObject("SELECT WORKFLOW_KEY FROM DIM_WORKFLOW WHERE WORKFLOW_CODE = ?", Integer.class, workflow);
        Integer sourceKey = jdbc.queryForObject("SELECT SOURCE_KEY FROM DIM_SOURCE WHERE SOURCE_CODE = ?", Integer.class, source);
        Integer dateKey = jdbc.queryForObject("SELECT DATE_KEY FROM DIM_DATE WHERE CALENDAR_DATE = ?", Integer.class, Date.valueOf(date));
        jdbc.update("INSERT INTO FACT_FEED_RECORD (MESSAGE_ID, RECORD_INDEX, EVENT_KEY, VERSION_NO, IS_LATEST, MODEL_KEY, WORKFLOW_KEY, SOURCE_KEY, VALIDATION_FLAG, REASON_CODE, BUSINESS_DATE_KEY, RECEIVED_TS) "
                + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", messageId, recordIndex, eventKey, version, latest,
                modelKey, workflowKey, sourceKey, validation, reason, dateKey,
                java.sql.Timestamp.from(OffsetDateTime.now(ZoneOffset.UTC).toInstant()));
    }

    private static void seedSignControl(String eventKey, double notional, String businessLine, boolean closed) {
        Integer factKey = seedControlFact(eventKey, "TRADE_AMEND", "OPEN", closed);
        jdbc.update("INSERT INTO DTL_SIGN (FACT_KEY, CONTROL_TYPE, BOOK_OR_GROUP, BUSINESS_LINE, OWNER_UID, OWNER_NAME, REGION, NOTIONAL_EUR, CURRENCY) "
                + "VALUES (?, 'AMEND', 'P6-Q3', ?, 'u12345', 'Ada Test', 'EMEA', ?, 'EUR')",
                factKey, businessLine, notional);
    }

    private static void seedAlert(String eventKey, String subjectUid, String reviewerUid) {
        jdbc.update("INSERT INTO FACT_FEED_RECORD (MESSAGE_ID, RECORD_INDEX, EVENT_KEY, VERSION_NO, IS_LATEST, VALIDATION_FLAG, RECEIVED_TS) "
                        + "VALUES (?, 0, ?, 1, true, true, ?)",
                "P6-ALERT", eventKey, java.sql.Timestamp.from(OffsetDateTime.now(ZoneOffset.UTC).toInstant()));
        Long factKey = jdbc.queryForObject("SELECT FACT_KEY FROM FACT_FEED_RECORD WHERE MESSAGE_ID = ?", Long.class, "P6-ALERT");
        jdbc.update("INSERT INTO DTL_ALERT (FACT_KEY, ALERT_TYPE, ESCALATED_TO, REVIEWER_UID, POLICY_CODE) "
                        + "VALUES (?, 'COMMS', 'COMPLIANCE', ?, 'POL-001')", factKey, reviewerUid);
        String uidColumn = System.getenv("SENTINEL_STORE_TEST_URL").startsWith("jdbc:oracle:") ? "\"UID\"" : "UID";
        Integer personKey = jdbc.queryForObject("SELECT PERSON_KEY FROM DIM_PERSON WHERE " + uidColumn + " = ?", Integer.class, subjectUid);
        jdbc.update("INSERT INTO CHILD_ALERT_SUBJECT (FACT_KEY, POSITION_NO, SUBJECT_UID, SUBJECT_PERSON_KEY) "
                        + "VALUES (?, 0, ?, ?)", factKey, subjectUid, personKey);
    }

    private static void seedBreach(String eventKey, String desk, String book, double breachValue, double limitValue) {
        String messageId = "P6-BREACH-" + eventKey;
        jdbc.update("INSERT INTO FACT_FEED_RECORD (MESSAGE_ID, RECORD_INDEX, EVENT_KEY, VERSION_NO, IS_LATEST, VALIDATION_FLAG, RECEIVED_TS) "
                        + "VALUES (?, 0, ?, 1, true, true, ?)",
                messageId, eventKey, java.sql.Timestamp.from(OffsetDateTime.now(ZoneOffset.UTC).toInstant()));
        Long factKey = jdbc.queryForObject("SELECT FACT_KEY FROM FACT_FEED_RECORD WHERE MESSAGE_ID = ?", Long.class, messageId);
        jdbc.update("INSERT INTO DTL_BREACH (FACT_KEY, DESK_FAMILY, BREACH_TYPE, BOOK_CODE, BREACH_VALUE, LIMIT_VALUE, STRATEGY_OWNER_UID, IS_TECHNICAL, CURRENCY) "
                        + "VALUES (?, ?, 'VAR', ?, ?, ?, 'u12345', false, 'EUR')",
                factKey, desk, book, breachValue, limitValue);
    }

    private static Integer seedControlFact(String eventKey, String workflow, String status, boolean closed) {
        String messageId = "P6-" + eventKey;
        jdbc.update("INSERT INTO FACT_FEED_RECORD (MESSAGE_ID, RECORD_INDEX, EVENT_KEY, VERSION_NO, IS_LATEST, VALIDATION_FLAG, RECEIVED_TS) "
                        + "VALUES (?, 0, ?, 1, true, true, ?)",
                messageId, eventKey, java.sql.Timestamp.from(OffsetDateTime.now(ZoneOffset.UTC).toInstant()));
        Integer factKey = jdbc.queryForObject("SELECT FACT_KEY FROM FACT_FEED_RECORD WHERE MESSAGE_ID = ?", Integer.class, messageId);
        jdbc.update("INSERT INTO CONTROL_EVENT (EVENT_KEY, MODEL_CODE, WORKFLOW_CODE, STATUS, OWNER_UID, VERSION_NO, LAST_MODIFIED, IS_CLOSED, LATEST_FACT_KEY) "
                        + "VALUES (?, 'M-SIGN', ?, ?, 'u12345', 1, ?, ?, ?)",
                eventKey, workflow, status, java.sql.Timestamp.from(OffsetDateTime.now(ZoneOffset.UTC).toInstant()), closed, factKey);
        return factKey;
    }
}
