package com.meridian.sentinel.store.feed;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.UUID;
import java.util.stream.Stream;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.meridian.sentinel.store.directory.DirectoryCsvLoader;
import liquibase.Contexts;
import liquibase.LabelExpression;
import liquibase.Liquibase;
import liquibase.database.Database;
import liquibase.database.DatabaseFactory;
import liquibase.database.jvm.JdbcConnection;
import liquibase.resource.ClassLoaderResourceAccessor;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.core.io.ByteArrayResource;
import org.springframework.core.io.DefaultResourceLoader;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;

@EnabledIfEnvironmentVariable(named = "SENTINEL_STORE_TEST_URL", matches = ".+")
class FeedRecordWriterDatabaseTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static JdbcTemplate jdbc;
    private static FeedRecordWriter writer;
    private static TransactionTemplate transaction;

    @BeforeAll
    static void configureDatabase() throws Exception {
        DriverManagerDataSource dataSource = new DriverManagerDataSource(System.getenv("SENTINEL_STORE_TEST_URL"),
                System.getenv("SENTINEL_STORE_TEST_USERNAME"), System.getenv("SENTINEL_STORE_TEST_PASSWORD"));
        try (Connection connection = dataSource.getConnection()) {
            Database database = DatabaseFactory.getInstance()
                    .findCorrectDatabaseImplementation(new JdbcConnection(connection));
            new Liquibase("db/changelog/db.changelog-master.xml", new ClassLoaderResourceAccessor(), database)
                    .update(new Contexts(), new LabelExpression());
        }
        jdbc = new JdbcTemplate(dataSource);
        writer = new FeedRecordWriter(jdbc, new DefaultResourceLoader());
        transaction = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
    }

    @Test
    void persistsAcceptedSignAndResolvesKnownOwner() throws Exception {
        JsonNode envelope = firstEnvelope("sign");
        ObjectNode header = uniqueHeader(envelope);
        ObjectNode record = envelope.path("records").get(0).deepCopy();
        String uid = "u" + String.format("%05d", Math.abs(UUID.randomUUID().hashCode() % 100000));
        String personUidColumn = System.getenv("SENTINEL_STORE_TEST_URL").startsWith("jdbc:oracle:") ? "\"UID\"" : "UID";
        jdbc.update("INSERT INTO DIM_PERSON (" + personUidColumn + ", NAME, DESK, REGION, ACTIVE) VALUES (?, ?, ?, ?, ?)",
                uid, "Phase Test", "RATES", "EMEA", true);
        ((ObjectNode) record.path("mandatory")).put("ownerUid", uid);

        long factKey = write(header, record, 0, true, null);

        assertEquals(record.path("common").path("eventKey").asText(),
                jdbc.queryForObject("SELECT EVENT_KEY FROM FACT_FEED_RECORD WHERE FACT_KEY = ?", String.class, factKey));
        assertEquals(uid, jdbc.queryForObject("SELECT OWNER_UID FROM DTL_SIGN WHERE FACT_KEY = ?", String.class, factKey));
        assertNotNull(jdbc.queryForObject("SELECT OWNER_PERSON_KEY FROM DTL_SIGN WHERE FACT_KEY = ?", Long.class, factKey));
        assertNotNull(jdbc.queryForObject("SELECT BUSINESS_DATE_KEY FROM FACT_FEED_RECORD WHERE FACT_KEY = ?", Long.class, factKey));
        OffsetDateTime storedTimestamp = jdbc.queryForObject(
            "SELECT LAST_MODIFIED FROM FACT_FEED_RECORD WHERE FACT_KEY = ?",
            (result, row) -> result.getObject(1, OffsetDateTime.class), factKey);
        assertNotNull(storedTimestamp);
        assertEquals(OffsetDateTime.parse(record.path("common").path("lastModified").asText()).toInstant(),
            storedTimestamp.toInstant());
    }

    @Test
    void preservesUnknownPersonAndMissingFieldsInRejectedFact() throws Exception {
        JsonNode envelope = firstEnvelope("sign");
        ObjectNode header = uniqueHeader(envelope);
        ObjectNode record = envelope.path("records").get(0).deepCopy();
        ObjectNode mandatory = (ObjectNode) record.path("mandatory");
        mandatory.put("ownerUid", "u99999");
        mandatory.remove("ownerName");

        long factKey = write(header, record, 0, false, "UNKNOWN_UID:ownerUid");

        assertEquals("u99999", jdbc.queryForObject("SELECT OWNER_UID FROM DTL_SIGN WHERE FACT_KEY = ?", String.class, factKey));
        assertNull(jdbc.queryForObject("SELECT OWNER_PERSON_KEY FROM DTL_SIGN WHERE FACT_KEY = ?", Long.class, factKey));
        assertNull(jdbc.queryForObject("SELECT OWNER_NAME FROM DTL_SIGN WHERE FACT_KEY = ?", String.class, factKey));
        assertEquals("UNKNOWN_UID:ownerUid", jdbc.queryForObject(
                "SELECT REASON_CODE FROM FACT_FEED_RECORD WHERE FACT_KEY = ?", String.class, factKey));
    }

    @Test
    void doesNotTruncateDistinctOverlongEventKeys() throws Exception {
        JsonNode envelope = firstEnvelope("sign");
        ObjectNode header = uniqueHeader(envelope);
        ObjectNode first = envelope.path("records").get(0).deepCopy();
        ObjectNode second = first.deepCopy();
        ((ObjectNode) first.path("common")).put("eventKey", "X".repeat(64) + "A");
        ((ObjectNode) second.path("common")).put("eventKey", "X".repeat(64) + "B");

        long firstKey = write(header, first, 0, false, "SCHEMA_LENGTH:common.eventKey");
        long secondKey = write(header, second, 1, false, "SCHEMA_LENGTH:common.eventKey");

        assertTrue(firstKey != secondKey);
        assertNull(jdbc.queryForObject("SELECT EVENT_KEY FROM FACT_FEED_RECORD WHERE FACT_KEY = ?", String.class, firstKey));
        assertNull(jdbc.queryForObject("SELECT EVENT_KEY FROM FACT_FEED_RECORD WHERE FACT_KEY = ?", String.class, secondKey));
        assertNotNull(jdbc.queryForObject("SELECT RAW_FILE_PATH FROM FACT_FEED_RECORD WHERE FACT_KEY = ?", String.class, firstKey));
    }

    @Test
    void rejectsUnrepresentableAcceptedFieldsInsteadOfDiscardingThem() throws Exception {
        JsonNode envelope = firstEnvelope("sign");
        ObjectNode header = uniqueHeader(envelope);
        ObjectNode record = envelope.path("records").get(0).deepCopy();
        ((ObjectNode) record.path("mandatory")).put("ownerName", "N".repeat(201));

        IllegalArgumentException exception = assertThrows(IllegalArgumentException.class,
                () -> write(header, record, 0, true, null));

        assertTrue(exception.getMessage().contains("ownerName"));
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM FACT_FEED_RECORD WHERE MESSAGE_ID = ?",
                Integer.class, header.path("messageId").asText()));
    }

    @Test
    void writesAlertSubjectsAndBreachLimitsFromPack() throws Exception {
        JsonNode alert = firstEnvelope("alert");
        ObjectNode alertRecord = alert.path("records").get(0).deepCopy();
        long alertKey = write(uniqueHeader(alert), alertRecord, 0, true, null);
        assertEquals(alertRecord.path("mandatory").path("subjectIds").size(),
                jdbc.queryForObject("SELECT COUNT(*) FROM CHILD_ALERT_SUBJECT WHERE FACT_KEY = ?", Integer.class, alertKey));

        JsonNode breach = firstEnvelope("breach");
        ObjectNode breachRecord = breach.path("records").get(0).deepCopy();
        long breachKey = write(uniqueHeader(breach), breachRecord, 0, true, null);
        JsonNode limits = breachRecord.path("extra").path("context").path("limits");
        assertEquals(limits.size(), jdbc.queryForObject(
                "SELECT COUNT(*) FROM CHILD_BREACH_LIMIT WHERE FACT_KEY = ?", Integer.class, breachKey));
        assertEquals(limits.get(0).path("level").asText(), jdbc.queryForObject(
                "SELECT LIMIT_LEVEL FROM CHILD_BREACH_LIMIT WHERE FACT_KEY = ? AND POSITION_NO = 0", String.class, breachKey));
        assertTrue(jdbc.queryForObject("SELECT COUNT(*) FROM FACT_EXTRA_FIELD WHERE FACT_KEY = ?", Integer.class, breachKey) > 0);
    }

    @Test
    void duplicateIdentityRollsBackWithoutAdditionalFact() throws Exception {
        JsonNode envelope = firstEnvelope("sign");
        ObjectNode header = uniqueHeader(envelope);
        ObjectNode record = envelope.path("records").get(0).deepCopy();
        write(header, record, 0, true, null);

        assertThrows(DataIntegrityViolationException.class, () -> write(header, record, 0, true, null));
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM FACT_FEED_RECORD WHERE MESSAGE_ID = ?",
                Integer.class, header.path("messageId").asText()));
    }

            @Test
            void extraWriteFailureRollsBackOnlyExtras() throws Exception {
            String constraint = "CK_EXTRA_" + UUID.randomUUID().toString().replace("-", "").substring(0, 10);
            jdbc.execute("ALTER TABLE FACT_EXTRA_FIELD ADD CONSTRAINT " + constraint
                + " CHECK (VALUE_STR IS NULL OR VALUE_STR <> 'PHASE2_EXTRA_FAILURE')");
            JsonNode envelope = firstEnvelope("sign");
            ObjectNode record = envelope.path("records").get(0).deepCopy();
            ObjectNode extra = record.path("extra").isObject()
                ? (ObjectNode) record.path("extra") : record.putObject("extra");
            extra.put("phase2Failure", "PHASE2_EXTRA_FAILURE");

            long factKey = write(uniqueHeader(envelope), record, 0, true, null);

            assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM FACT_FEED_RECORD WHERE FACT_KEY = ?", Integer.class, factKey));
            assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM DTL_SIGN WHERE FACT_KEY = ?", Integer.class, factKey));
            assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM FACT_EXTRA_FIELD WHERE FACT_KEY = ?", Integer.class, factKey));
            }

        @Test
        void oracleDirectoryMergeUpsertsRepeatedUid() {
            Assumptions.assumeTrue(System.getenv("SENTINEL_STORE_TEST_URL").startsWith("jdbc:oracle:"));
            String uid = "u" + String.format("%05d", Math.abs(UUID.randomUUID().hashCode() % 100000));
            String csv = "uid,name,desk,region,active\n" + uid + ",First Name,RATES,EMEA,Y\n"
                    + uid + ",Updated Name,FX,AMER,N\n";
            ByteArrayResource resource = new ByteArrayResource(csv.getBytes(StandardCharsets.UTF_8));
            DirectoryCsvLoader loader = new DirectoryCsvLoader(jdbc, new DefaultResourceLoader(), 50, 2);

            assertEquals(Integer.valueOf(2), transaction.execute(status -> loader.load(resource)));
            Long personKey = jdbc.queryForObject("SELECT PERSON_KEY FROM DIM_PERSON WHERE \"UID\" = ?", Long.class, uid);
            assertEquals(Integer.valueOf(2), transaction.execute(status -> loader.load(resource)));

            assertEquals(personKey, jdbc.queryForObject("SELECT PERSON_KEY FROM DIM_PERSON WHERE \"UID\" = ?", Long.class, uid));
            assertEquals("Updated Name", jdbc.queryForObject("SELECT NAME FROM DIM_PERSON WHERE \"UID\" = ?", String.class, uid));
            assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM DIM_PERSON WHERE \"UID\" = ?", Integer.class, uid));
        }

    private static long write(ObjectNode header, ObjectNode record, int index, boolean accepted, String reason) {
        FeedRecordInput input = new FeedRecordInput(header, record, index, 1, accepted, accepted, reason,
                OffsetDateTime.now(ZoneOffset.UTC), "sentinel.feed.test", 0, 1L, "archive/test/record.json");
        Long result = transaction.execute(status -> writer.write(input));
        assertNotNull(result);
        return result;
    }

    private static JsonNode firstEnvelope(String topic) throws Exception {
        try (Stream<String> lines = Files.lines(Path.of("data", "kafka", "sentinel.feed." + topic + ".jsonl"))) {
            return MAPPER.readTree(lines.findFirst().orElseThrow());
        }
    }

    private static ObjectNode uniqueHeader(JsonNode envelope) {
        ObjectNode header = envelope.path("header").deepCopy();
        header.put("messageId", "PHASE2-" + UUID.randomUUID());
        return header;
    }
}