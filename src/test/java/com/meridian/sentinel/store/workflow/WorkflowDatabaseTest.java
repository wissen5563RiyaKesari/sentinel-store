package com.meridian.sentinel.store.workflow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Stream;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.meridian.sentinel.store.feed.FeedRecordInput;
import com.meridian.sentinel.store.feed.FeedRecordWriter;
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
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;

@EnabledIfEnvironmentVariable(named = "SENTINEL_STORE_TEST_URL", matches = ".+")
class WorkflowDatabaseTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static JdbcTemplate jdbc;
    private static WorkflowEngine engine;
    private static MessageProgressStore progress;
    private static TransactionTemplate transaction;
    private static JsonNode sample;
    private static String caseTable;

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
        FeedRecordWriter writer = new FeedRecordWriter(jdbc, new DefaultResourceLoader());
        engine = new WorkflowEngine(jdbc, writer);
        progress = new MessageProgressStore(jdbc);
        transaction = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
        caseTable = "P3_CASE_" + UUID.randomUUID().toString().replace("-", "").substring(0, 10);
        jdbc.execute("CREATE TABLE " + caseTable + " (MESSAGE_ID VARCHAR(100) NOT NULL, "
            + "RECORD_INDEX INTEGER NOT NULL, UNIQUE (MESSAGE_ID, RECORD_INDEX))");
        try (Stream<String> lines = Files.lines(Path.of("data", "kafka", "sentinel.feed.breach.jsonl"))) {
            sample = MAPPER.readTree(lines.findFirst().orElseThrow());
        }
    }

    @Test
    void appliesVersionsAndPreservesProtectedFieldAndGuardOrder() {
        String eventKey = key();
        WorkflowEngine.Result created = apply(input(eventKey, "CREATE", "2026-11-02T06:00:00Z", "OPEN", false));
        assertEquals(WorkflowEngine.Outcome.ACCEPTED_CREATE, created.outcome());
        assertEquals(1, created.versionNumber());
        assertEquals(WorkflowEngine.Outcome.CREATE_EXISTING_IGNORED,
                apply(input(eventKey, "CREATE", "2026-11-02T06:01:00Z", "OPEN", false)).outcome());
        WorkflowEngine.Result missing = apply(input(key(), "UPDATE", "2026-11-02T06:01:00Z", "OPEN", false));
        assertEquals(WorkflowEngine.Outcome.REJECT_BUSINESS_RULE, missing.outcome());
        assertEquals("NO_OPEN_EVENT", missing.reasonCode());

        FeedRecordInput update = input(eventKey, "UPDATE", "2026-11-02T06:02:00Z", "REVIEW", true);
        WorkflowEngine.Result updated = apply(update);
        assertEquals(WorkflowEngine.Outcome.ACCEPTED_UPDATE, updated.outcome());
        assertEquals(2, updated.versionNumber());
        assertEquals("PROTECTED_FIELD_IGNORED:isTechnical", updated.reasonCode());
        assertTrue(update.record().path("mandatory").path("isTechnical").booleanValue());
        WorkflowEngine.Result closed = apply(input(eventKey, "CLOSE", "2026-11-02T06:03:00Z", "CLOSED", true));
        assertEquals(WorkflowEngine.Outcome.ACCEPTED_CLOSE, closed.outcome());
        assertEquals(3, closed.versionNumber());
        assertEquals("PROTECTED_FIELD_IGNORED:isTechnical", closed.reasonCode());
        assertEquals(WorkflowEngine.Outcome.STALE_IGNORED,
                apply(input(eventKey, "UPDATE", "2026-11-02T06:03:00Z", "OPEN", false)).outcome());
        WorkflowEngine.Result afterClose = apply(input(eventKey, "UPDATE", "2026-11-02T06:04:00Z", "OPEN", false));
        assertEquals(WorkflowEngine.Outcome.REJECT_BUSINESS_RULE, afterClose.outcome());
        assertEquals("EVENT_CLOSED", afterClose.reasonCode());

        assertEquals(3, jdbc.queryForObject("SELECT VERSION_NO FROM CONTROL_EVENT WHERE EVENT_KEY = ?", Integer.class, eventKey));
        assertEquals("CLOSED", jdbc.queryForObject("SELECT STATUS FROM CONTROL_EVENT WHERE EVENT_KEY = ?", String.class, eventKey));
        assertTrue(Boolean.TRUE.equals(jdbc.queryForObject("SELECT IS_CLOSED FROM CONTROL_EVENT WHERE EVENT_KEY = ?", Boolean.class, eventKey)));
        OffsetDateTime storedTimestamp = jdbc.queryForObject("SELECT LAST_MODIFIED FROM CONTROL_EVENT WHERE EVENT_KEY = ?",
            (result, row) -> result.getObject(1, OffsetDateTime.class), eventKey);
        assertNotNull(storedTimestamp);
        assertEquals(OffsetDateTime.parse("2026-11-02T06:03:00Z").toInstant(), storedTimestamp.toInstant());
        assertEquals(3, countFacts(eventKey));
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM FACT_FEED_RECORD WHERE EVENT_KEY = ? AND IS_LATEST = ?",
                Integer.class, eventKey, true));
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM DTL_BREACH d JOIN FACT_FEED_RECORD f "
                + "ON d.FACT_KEY = f.FACT_KEY WHERE f.EVENT_KEY = ? AND d.IS_TECHNICAL = ?", Integer.class, eventKey, true));
        assertEquals(2, jdbc.queryForObject("SELECT COUNT(*) FROM FACT_FEED_RECORD WHERE EVENT_KEY = ? AND REASON_CODE = ?",
                Integer.class, eventKey, "PROTECTED_FIELD_IGNORED:isTechnical"));
    }

    @Test
    void concurrentCreatesHaveOneWinner() throws Exception {
        String eventKey = key();
        List<WorkflowEngine.Result> results = concurrent(
                () -> apply(input(eventKey, "CREATE", "2026-11-02T06:00:00Z", "OPEN", false)),
                () -> apply(input(eventKey, "CREATE", "2026-11-02T06:00:00Z", "OPEN", false)));

        assertEquals(1, results.stream().filter(result -> result.outcome() == WorkflowEngine.Outcome.ACCEPTED_CREATE).count());
        assertEquals(1, results.stream().filter(result -> result.outcome() == WorkflowEngine.Outcome.CREATE_EXISTING_IGNORED).count());
        assertEquals(1, countFacts(eventKey));
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM CONTROL_EVENT WHERE EVENT_KEY = ?", Integer.class, eventKey));
    }

    @Test
    void rejectedCreateReleasesReservationAndDoesNotMutateEventOrFacts() {
        String eventKey = key();
        FeedRecordInput create = input(eventKey, "CREATE", "2026-11-02T06:00:00Z", "OPEN", false);

        WorkflowEngine.Result rejected = transaction.execute(status -> engine.apply(create, (event, people) -> {
            assertTrue(event.isEmpty());
            return Optional.of("UNKNOWN_UID:strategyOwnerUid");
        }));

        assertEquals(WorkflowEngine.Outcome.REFERENTIAL_WAIT, rejected.outcome());
        assertEquals("UNKNOWN_UID:strategyOwnerUid", rejected.reasonCode());
        assertEquals(0, countFacts(eventKey));
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM CONTROL_EVENT WHERE EVENT_KEY = ?", Integer.class, eventKey));
        assertEquals(WorkflowEngine.Outcome.ACCEPTED_CREATE, apply(create).outcome());
    }

    @Test
    void failingCreateCheckRollsBackReservation() {
        String eventKey = key();
        FeedRecordInput create = input(eventKey, "CREATE", "2026-11-02T06:00:00Z", "OPEN", false);
        assertThrows(IllegalStateException.class, () -> transaction.execute(status -> engine.apply(create, (event, people) -> {
            throw new IllegalStateException("directory unavailable");
        })));
        assertEquals(0, countFacts(eventKey));
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM CONTROL_EVENT WHERE EVENT_KEY = ?", Integer.class, eventKey));
    }

    @Test
    void rejectedUpdateLeavesEventAndFactsUnchanged() {
        String eventKey = key();
        apply(input(eventKey, "CREATE", "2026-11-02T06:00:00Z", "OPEN", false));
        FeedRecordInput update = input(eventKey, "UPDATE", "2026-11-02T06:01:00Z", "REVIEW", false);

        WorkflowEngine.Result rejected = transaction.execute(status -> engine.apply(update,
                (event, people) -> Optional.of("UNKNOWN_UID:strategyOwnerUid")));

        assertEquals(WorkflowEngine.Outcome.REFERENTIAL_WAIT, rejected.outcome());
        assertEquals(1, countFacts(eventKey));
        assertEquals(1, jdbc.queryForObject("SELECT VERSION_NO FROM CONTROL_EVENT WHERE EVENT_KEY = ?", Integer.class, eventKey));
        assertEquals("OPEN", jdbc.queryForObject("SELECT STATUS FROM CONTROL_EVENT WHERE EVENT_KEY = ?", String.class, eventKey));
    }

    @Test
    void staleAndClosedGuardsDoNotInvokeDirectoryCheck() {
        String eventKey = key();
        apply(input(eventKey, "CREATE", "2026-11-02T06:00:00Z", "OPEN", false));
        apply(input(eventKey, "CLOSE", "2026-11-02T06:01:00Z", "CLOSED", false));
        WorkflowEngine.StatefulCheck unexpected = (event, people) -> {
            throw new AssertionError("Directory check ran before the state guard.");
        };
        assertEquals(WorkflowEngine.Outcome.STALE_IGNORED, transaction.execute(status -> engine.apply(
                input(eventKey, "UPDATE", "2026-11-02T06:01:00Z", "OPEN", false), unexpected)).outcome());
        WorkflowEngine.Result closed = transaction.execute(status -> engine.apply(
                input(eventKey, "UPDATE", "2026-11-02T06:02:00Z", "OPEN", false), unexpected));
        assertEquals(WorkflowEngine.Outcome.REJECT_BUSINESS_RULE, closed.outcome());
        assertEquals("EVENT_CLOSED", closed.reasonCode());
        assertEquals(2, countFacts(eventKey));
        assertEquals(2, jdbc.queryForObject("SELECT VERSION_NO FROM CONTROL_EVENT WHERE EVENT_KEY = ?",
                Integer.class, eventKey));
        assertEquals("CLOSED", jdbc.queryForObject("SELECT STATUS FROM CONTROL_EVENT WHERE EVENT_KEY = ?",
                String.class, eventKey));
    }

    @Test
    void concurrentKnownAndUnknownCreatesRespectFirstFailure() throws Exception {
        String eventKey = key();
        FeedRecordInput create = input(eventKey, "CREATE", "2026-11-02T06:00:00Z", "OPEN", false);
        List<WorkflowEngine.Result> results = concurrent(
                () -> transaction.execute(status -> engine.apply(create, (event, people) -> Optional.empty())),
                () -> transaction.execute(status -> engine.apply(create,
                        (event, people) -> Optional.of("UNKNOWN_UID:strategyOwnerUid"))));

        assertEquals(1, results.stream().filter(result -> result.outcome() == WorkflowEngine.Outcome.ACCEPTED_CREATE).count());
        assertEquals(1, results.stream().filter(result -> result.outcome() == WorkflowEngine.Outcome.REFERENTIAL_WAIT
                || result.outcome() == WorkflowEngine.Outcome.CREATE_EXISTING_IGNORED).count());
        assertEquals(1, countFacts(eventKey));
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM CONTROL_EVENT WHERE EVENT_KEY = ?", Integer.class, eventKey));
    }

    @Test
    void competingCreateWaitsForReservedKeyBeforeDirectoryDecision() throws Exception {
        String eventKey = key();
        FeedRecordInput create = input(eventKey, "CREATE", "2026-11-02T06:00:00Z", "OPEN", false);
        CountDownLatch reserved = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch competing = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<WorkflowEngine.Result> first = executor.submit(() -> transaction.execute(status ->
                    engine.apply(create, (event, people) -> {
                        reserved.countDown();
                        try {
                            if (!release.await(30, TimeUnit.SECONDS)) {
                                throw new IllegalStateException("Reservation was not released.");
                            }
                        } catch (InterruptedException exception) {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException("Reservation wait interrupted.", exception);
                        }
                        return Optional.empty();
                    })));
            assertTrue(reserved.await(30, TimeUnit.SECONDS));
            Future<WorkflowEngine.Result> second = executor.submit(() -> transaction.execute(status -> {
                competing.countDown();
                return engine.apply(create, (event, people) -> Optional.of("UNKNOWN_UID:strategyOwnerUid"));
            }));
            assertTrue(competing.await(30, TimeUnit.SECONDS));
            assertThrows(TimeoutException.class, () -> second.get(500, TimeUnit.MILLISECONDS));
            release.countDown();
            assertEquals(WorkflowEngine.Outcome.ACCEPTED_CREATE, first.get(60, TimeUnit.SECONDS).outcome());
            assertEquals(WorkflowEngine.Outcome.CREATE_EXISTING_IGNORED, second.get(60, TimeUnit.SECONDS).outcome());
            assertEquals(1, countFacts(eventKey));
        } finally {
            release.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void concurrentEqualVersionUpdatesDoNotLoseAWrite() throws Exception {
        String eventKey = key();
        apply(input(eventKey, "CREATE", "2026-11-02T06:00:00Z", "OPEN", false));
        List<WorkflowEngine.Result> results = concurrent(
                () -> apply(input(eventKey, "UPDATE", "2026-11-02T06:01:00Z", "FIRST", false)),
                () -> apply(input(eventKey, "UPDATE", "2026-11-02T06:01:00Z", "SECOND", false)));

        assertEquals(1, results.stream().filter(result -> result.outcome() == WorkflowEngine.Outcome.ACCEPTED_UPDATE).count());
        assertEquals(1, results.stream().filter(result -> result.outcome() == WorkflowEngine.Outcome.STALE_IGNORED).count());
        assertEquals(2, countFacts(eventKey));
        assertEquals(2, jdbc.queryForObject("SELECT VERSION_NO FROM CONTROL_EVENT WHERE EVENT_KEY = ?", Integer.class, eventKey));
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM FACT_FEED_RECORD WHERE EVENT_KEY = ? AND IS_LATEST = ?",
                Integer.class, eventKey, true));
    }

    @Test
    void resumesPartialMessageAfterRollbackWithoutRepeatingCommittedRecords() {
        String messageId = "PHASE3-" + UUID.randomUUID();
        MessageIdentity identity = MessageIdentity.deliveryId(messageId);
        String firstKey = key();
        String secondKey = key();
        process(identity, input(messageId, firstKey, 0), 2);

        assertThrows(IllegalStateException.class, () -> transaction.execute(status -> {
            assertEquals(MessageProgressStore.RecordStatus.READY, progress.beginRecord(identity, 2, 1));
            engine.apply(input(messageId, secondKey, 1));
            progress.finishRecord(identity, 2, 1);
            throw new IllegalStateException("simulated crash before commit");
        }));
        assertEquals(0, countFacts(secondKey));
        assertEquals(MessageProgressStore.RecordStatus.RECORD_COMPLETE,
                transaction.execute(status -> progress.beginRecord(identity, 2, 0)));
        process(identity, input(messageId, secondKey, 1), 2);
        assertEquals(MessageProgressStore.RecordStatus.MESSAGE_COMPLETE,
                transaction.execute(status -> progress.beginRecord(identity, 2, 0)));
        assertEquals(1, countFacts(firstKey));
        assertEquals(1, countFacts(secondKey));
        assertEquals(2, jdbc.queryForObject("SELECT COUNT(*) FROM PROCESSED_RECORD WHERE IDENTITY_TYPE = ? AND IDENTITY_VALUE = ?",
                Integer.class, identity.type().name(), identity.value()));
        assertThrows(IllegalArgumentException.class,
                () -> transaction.execute(status -> progress.beginRecord(identity, 3, 0)));
    }

    @Test
    void malformedDigestDoesNotCollideWithValidDeliveryId() {
        MessageIdentity raw = MessageIdentity.unparseable(("not valid json " + UUID.randomUUID())
            .getBytes(StandardCharsets.UTF_8));
        MessageIdentity delivery = MessageIdentity.deliveryId(raw.value());
        assertFalse(raw.equals(delivery));
        assertEquals(MessageProgressStore.RecordStatus.READY, transaction.execute(status -> {
            MessageProgressStore.RecordStatus result = progress.beginRecord(raw, 1, 0);
            progress.finishRecord(raw, 1, 0);
            return result;
        }));
        assertEquals(MessageProgressStore.RecordStatus.READY, transaction.execute(status -> {
            MessageProgressStore.RecordStatus result = progress.beginRecord(delivery, 1, 0);
            progress.finishRecord(delivery, 1, 0);
            return result;
        }));
        assertEquals(MessageProgressStore.RecordStatus.MESSAGE_COMPLETE,
                transaction.execute(status -> progress.beginRecord(raw, 1, 0)));
        assertEquals(2, jdbc.queryForObject("SELECT COUNT(*) FROM PROCESSED_MESSAGE WHERE IDENTITY_VALUE = ?",
                Integer.class, raw.value()));
        assertThrows(IllegalArgumentException.class,
                () -> transaction.execute(status -> progress.beginRecord(raw, 2, 0)));
    }

    @Test
    void concurrentDuplicateDeliveriesHaveOneRecordEffect() throws Exception {
        String messageId = "PHASE3-" + UUID.randomUUID();
        String eventKey = key();
        MessageIdentity identity = MessageIdentity.deliveryId(messageId);
        Callable<MessageProgressStore.RecordStatus> delivery = () -> transaction.execute(status -> {
            MessageProgressStore.RecordStatus result = progress.beginRecord(identity, 1, 0);
            if (result == MessageProgressStore.RecordStatus.READY) {
                assertEquals(WorkflowEngine.Outcome.ACCEPTED_CREATE,
                        engine.apply(input(messageId, eventKey, 0)).outcome());
                progress.finishRecord(identity, 1, 0);
            }
            return result;
        });

        List<MessageProgressStore.RecordStatus> results = concurrent(delivery, delivery);

        assertEquals(1, results.stream().filter(result -> result == MessageProgressStore.RecordStatus.READY).count());
        assertEquals(1, results.stream().filter(result -> result == MessageProgressStore.RecordStatus.MESSAGE_COMPLETE).count());
        assertEquals(1, countFacts(eventKey));
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM PROCESSED_RECORD WHERE IDENTITY_TYPE = ? AND IDENTITY_VALUE = ?",
                Integer.class, identity.type().name(), identity.value()));
    }

            @Test
            void duplicateDeliveryDoesNotRepeatRejectedCaseEffect() {
            String messageId = "PHASE3-" + UUID.randomUUID();
            String eventKey = key();
            MessageIdentity identity = MessageIdentity.deliveryId(messageId);
            FeedRecordInput source = input(eventKey, "UPDATE", "2026-11-02T06:00:00Z", "OPEN", false);
            ObjectNode header = source.header().deepCopy();
            header.put("messageId", messageId);
            FeedRecordInput unknown = new FeedRecordInput(header, source.record(), 0, 0, false, true, null,
                source.receivedAt(), source.topic(), source.partition(), source.offset(), source.rawFilePath());

            transaction.executeWithoutResult(status -> {
                assertEquals(MessageProgressStore.RecordStatus.READY, progress.beginRecord(identity, 1, 0));
                WorkflowEngine.Result result = engine.apply(unknown);
                assertEquals("NO_OPEN_EVENT", result.reasonCode());
                jdbc.update("INSERT INTO " + caseTable + " (MESSAGE_ID, RECORD_INDEX) VALUES (?, ?)", messageId, 0);
                progress.finishRecord(identity, 1, 0);
            });
            assertEquals(MessageProgressStore.RecordStatus.MESSAGE_COMPLETE,
                transaction.execute(status -> progress.beginRecord(identity, 1, 0)));
            assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM " + caseTable + " WHERE MESSAGE_ID = ?",
                Integer.class, messageId));
            assertEquals(0, countFacts(eventKey));
            }

            @Test
            void factFailureRollsBackNewControlEvent() {
            String eventKey = key();
            FeedRecordInput source = input(eventKey, "CREATE", "2026-11-02T06:00:00Z", "OPEN", false);
            FeedRecordInput invalid = new FeedRecordInput(source.header(), source.record(), source.recordIndex(),
                source.versionNumber(), source.latest(), source.accepted(), source.reasonCode(), source.receivedAt(),
                source.topic(), source.partition(), source.offset(), "X".repeat(1001));

            assertThrows(IllegalArgumentException.class, () -> apply(invalid));

            assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM CONTROL_EVENT WHERE EVENT_KEY = ?", Integer.class, eventKey));
            assertEquals(0, countFacts(eventKey));
            }

    private static void process(MessageIdentity identity, FeedRecordInput input, int recordCount) {
        transaction.executeWithoutResult(status -> {
            assertEquals(MessageProgressStore.RecordStatus.READY,
                    progress.beginRecord(identity, recordCount, input.recordIndex()));
            assertEquals(WorkflowEngine.Outcome.ACCEPTED_CREATE, engine.apply(input).outcome());
            progress.finishRecord(identity, recordCount, input.recordIndex());
        });
    }

    private static WorkflowEngine.Result apply(FeedRecordInput input) {
        WorkflowEngine.Result result = transaction.execute(status -> engine.apply(input));
        assertNotNull(result);
        return result;
    }

    private static FeedRecordInput input(String eventKey, String action, String modified, String status, boolean technical) {
        String messageId = "PHASE3-" + UUID.randomUUID();
        ObjectNode header = sample.path("header").deepCopy();
        header.put("messageId", messageId);
        ObjectNode record = sample.path("records").get(0).deepCopy();
        ObjectNode common = (ObjectNode) record.path("common");
        common.put("eventKey", eventKey);
        common.put("action", action);
        common.put("lastModified", modified);
        common.put("status", status);
        ((ObjectNode) record.path("mandatory")).put("isTechnical", technical);
        return new FeedRecordInput(header, record, 0, 0, false, true, null,
                OffsetDateTime.now(ZoneOffset.UTC), "sentinel.feed.breach", 0, 0L, "archive/phase3.json");
    }

    private static FeedRecordInput input(String messageId, String eventKey, int recordIndex) {
        FeedRecordInput source = input(eventKey, "CREATE", "2026-11-02T06:00:00Z", "OPEN", false);
        ObjectNode header = source.header().deepCopy();
        header.put("messageId", messageId);
        header.put("recordCount", 2);
        return new FeedRecordInput(header, source.record(), recordIndex, 0, false, true, null,
                source.receivedAt(), source.topic(), source.partition(), source.offset(), source.rawFilePath());
    }

    private static String key() {
        return "P3-" + UUID.randomUUID();
    }

    private static int countFacts(String eventKey) {
        Integer count = jdbc.queryForObject("SELECT COUNT(*) FROM FACT_FEED_RECORD WHERE EVENT_KEY = ?", Integer.class, eventKey);
        return count == null ? 0 : count;
    }

    private static <T> List<T> concurrent(Callable<T> first, Callable<T> second) throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(2);
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        try {
            List<Future<T>> futures = new ArrayList<>();
            for (Callable<T> task : List.of(first, second)) {
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    if (!start.await(30, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("Concurrent test did not start in time.");
                    }
                    return task.call();
                }));
            }
            assertTrue(ready.await(30, TimeUnit.SECONDS));
            start.countDown();
            return List.of(futures.get(0).get(60, TimeUnit.SECONDS), futures.get(1).get(60, TimeUnit.SECONDS));
        } finally {
            start.countDown();
            executor.shutdownNow();
        }
    }
}