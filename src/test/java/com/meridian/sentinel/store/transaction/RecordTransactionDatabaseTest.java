package com.meridian.sentinel.store.transaction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLTransientConnectionException;
import java.sql.Types;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.Locale;
import java.util.List;
import java.util.UUID;
import java.util.Set;
import java.util.stream.Stream;
import java.util.concurrent.atomic.AtomicInteger;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.meridian.sentinel.store.feed.FeedRecordInput;
import com.meridian.sentinel.store.feed.FeedRecordWriter;
import com.meridian.sentinel.store.transaction.HospitalCaseRepository.FailureClass;
import com.meridian.sentinel.store.transaction.RecordTransactionService.EnvelopeFailure;
import com.meridian.sentinel.store.transaction.RecordTransactionService.ProcessingResult;
import com.meridian.sentinel.store.transaction.RecordTransactionService.ProcessingStatus;
import com.meridian.sentinel.store.transaction.RecordTransactionService.Rejection;
import com.meridian.sentinel.store.workflow.MessageIdentity;
import com.meridian.sentinel.store.workflow.MessageProgressStore;
import com.meridian.sentinel.store.workflow.WorkflowEngine;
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
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.aop.framework.ProxyFactory;
import org.springframework.transaction.annotation.AnnotationTransactionAttributeSource;
import org.springframework.transaction.interceptor.TransactionInterceptor;
import org.springframework.transaction.support.TransactionTemplate;

@EnabledIfEnvironmentVariable(named = "SENTINEL_STORE_TEST_URL", matches = ".+")
class RecordTransactionDatabaseTest {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static DriverManagerDataSource dataSource;
    private static JdbcTemplate jdbc;
    private static TransactionTemplate transaction;
    private static RecordTransactionService service;
    private static JsonNode sample;

    @BeforeAll
    static void configureDatabase() throws Exception {
        dataSource = new DriverManagerDataSource(System.getenv("SENTINEL_STORE_TEST_URL"),
                System.getenv("SENTINEL_STORE_TEST_USERNAME"), System.getenv("SENTINEL_STORE_TEST_PASSWORD"));
        try (Connection connection = dataSource.getConnection()) {
            Database database = DatabaseFactory.getInstance()
                    .findCorrectDatabaseImplementation(new JdbcConnection(connection));
            new Liquibase("db/changelog/db.changelog-master.xml", new ClassLoaderResourceAccessor(), database)
                    .update(new Contexts(), new LabelExpression());
        }
        jdbc = new JdbcTemplate(dataSource);
        transaction = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
        service = service(new FeedRecordWriter(jdbc, new DefaultResourceLoader()));
        try (Stream<String> lines = Files.lines(Path.of("data", "kafka", "sentinel.feed.breach.jsonl"))) {
            sample = MAPPER.readTree(lines.findFirst().orElseThrow());
        }
    }

    @Test
    void acceptedAndValidationRejectedRecordsCommitTheirExpectedRows() {
        FeedRecordInput accepted = input(true, "CREATE");
        ProcessingResult acceptedResult = process(service, accepted, null);
        assertEquals("ACCEPTED_CREATE", acceptedResult.outcome());
        assertNotNull(acceptedResult.factKey());
        assertNull(acceptedResult.caseId());
        assertEquals(1, count("OUTCOME_LOG", messageId(accepted)));
        assertEquals(1, count("FACT_FEED_RECORD", messageId(accepted)));
        assertEquals(0, count("HOSPITAL_CASE", messageId(accepted)));
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM CONTROL_EVENT WHERE EVENT_KEY = ?", Integer.class,
                accepted.record().path("common").path("eventKey").asText()));

        FeedRecordInput rejected = input(false, "CREATE");
        ProcessingResult rejectedResult = process(service, rejected,
                new Rejection(FailureClass.VALIDATION, "SCHEMA_MISSING:mandatory.ownerUid", "REJECT_VALIDATION"));
        assertEquals("REJECT_VALIDATION", rejectedResult.outcome());
        assertNotNull(rejectedResult.factKey());
        assertNotNull(rejectedResult.caseId());
        assertEquals(1, count("OUTCOME_LOG", messageId(rejected)));
        assertEquals(1, count("FACT_FEED_RECORD", messageId(rejected)));
        assertEquals(1, count("HOSPITAL_CASE", messageId(rejected)));
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM HOSPITAL_CASE_EVENT WHERE CASE_ID = ?", Integer.class,
                rejectedResult.caseId()));
        assertEquals("NEW", jdbc.queryForObject("SELECT CASE_STATE FROM HOSPITAL_CASE WHERE CASE_ID = ?", String.class,
                rejectedResult.caseId()));
        assertEquals("LIMITGUARD", jdbc.queryForObject("SELECT SOURCE_SYSTEM FROM HOSPITAL_CASE WHERE CASE_ID = ?",
                String.class, rejectedResult.caseId()));
        assertEquals("MANDATE_BREACH", jdbc.queryForObject("SELECT WORKFLOW_CODE FROM HOSPITAL_CASE WHERE CASE_ID = ?",
                String.class, rejectedResult.caseId()));
        assertEquals("OPENED", jdbc.queryForObject("SELECT ACTION FROM HOSPITAL_CASE_EVENT WHERE CASE_ID = ?", String.class,
                rejectedResult.caseId()));
        OffsetDateTime created = jdbc.queryForObject("SELECT CREATED_TS FROM OUTCOME_LOG WHERE MESSAGE_ID = ?",
                (result, row) -> result.getObject(1, OffsetDateTime.class), messageId(rejected));
        assertNotNull(created);
        assertTrue(Math.abs(Duration.between(created.toInstant(), OffsetDateTime.now(ZoneOffset.UTC).toInstant()).toSeconds()) < 120);
    }

        @Test
        void outcomeAndCaseSchemaContainNoLobsAndEnvelopeFactLinkIsNullable() throws Exception {
                try (Connection connection = dataSource.getConnection()) {
                        DatabaseMetaData metadata = connection.getMetaData();
                        boolean postgres = metadata.getDatabaseProductName().toLowerCase().contains("postgresql");
                        for (String table : Set.of("OUTCOME_LOG", "HOSPITAL_CASE", "HOSPITAL_CASE_EVENT")) {
                                try (ResultSet columns = metadata.getColumns(connection.getCatalog(), connection.getSchema(),
                                                postgres ? table.toLowerCase() : table, null)) {
                                        int count = 0;
                                        while (columns.next()) {
                                                count++;
                                                int type = columns.getInt("DATA_TYPE");
                                                assertTrue(type != Types.CLOB && type != Types.BLOB && type != Types.NCLOB,
                                                                table + "." + columns.getString("COLUMN_NAME"));
                                                if (table.equals("HOSPITAL_CASE") && columns.getString("COLUMN_NAME").equalsIgnoreCase("FACT_KEY")) {
                                                        assertEquals(DatabaseMetaData.columnNullable, columns.getInt("NULLABLE"));
                                                }
                                        }
                                        assertTrue(count > 0, "Missing table: " + table);
                                }
                        }
                }
        }

        @Test
        void acceptedBreachUpdateRecordsProtectedFieldReason() {
                FeedRecordInput created = input(true, "CREATE");
                ((ObjectNode) created.record().path("mandatory")).put("isTechnical", false);
                assertEquals("ACCEPTED_CREATE", process(service, created, null).outcome());
                FeedRecordInput update = input(true, "UPDATE");
                ObjectNode common = (ObjectNode) update.record().path("common");
                common.put("eventKey", created.record().path("common").path("eventKey").asText());
                common.put("lastModified", "2026-11-03T00:00:00Z");
                ((ObjectNode) update.record().path("mandatory")).put("isTechnical", true);

                ProcessingResult result = process(service, update, null);

                assertEquals("ACCEPTED_UPDATE", result.outcome());
                assertEquals("PROTECTED_FIELD_IGNORED:isTechnical", result.reasonCode());
                assertEquals(result.reasonCode(), jdbc.queryForObject("SELECT REASON_CODE FROM OUTCOME_LOG WHERE MESSAGE_ID = ?",
                                String.class, messageId(update)));
                assertEquals(result.reasonCode(), jdbc.queryForObject("SELECT REASON_CODE FROM FACT_FEED_RECORD WHERE FACT_KEY = ?",
                                String.class, result.factKey()));
        }

    @Test
    void referentialCaseWaitsAndDuplicateDeliveryDoesNotOpenAnotherCase() {
        FeedRecordInput rejected = input(false, "CREATE");
        Rejection rejection = new Rejection(FailureClass.REFERENTIAL, "UNKNOWN_UID:strategyOwnerUid", "REFERENTIAL_WAIT");
        ProcessingResult first = process(service, rejected, rejection);
        ProcessingResult duplicate = process(service, rejected, rejection);

        assertEquals(ProcessingStatus.DUPLICATE_DELIVERY, duplicate.status());
        assertEquals("DUPLICATE_DELIVERY_IGNORED", duplicate.outcome());
        assertTrue(Boolean.TRUE.equals(jdbc.queryForObject("SELECT WAITING_REFERENCE FROM HOSPITAL_CASE WHERE CASE_ID = ?",
                Boolean.class, first.caseId())));
        assertEquals(1, count("FACT_FEED_RECORD", messageId(rejected)));
        assertEquals(1, count("HOSPITAL_CASE", messageId(rejected)));
        assertEquals(2, count("OUTCOME_LOG", messageId(rejected)));
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM OUTCOME_LOG WHERE MESSAGE_ID = ? AND RECORD_INDEX IS NULL",
                Integer.class, messageId(rejected)));
    }

    @Test
    void processDeliveryValidatesOnceAndDuplicateSkipsCallbackAgainstRealStore() {
        FeedRecordInput accepted = input(true, "CREATE");
        MessageIdentity identity = MessageIdentity.deliveryId(messageId(accepted));
        AtomicInteger callbacks = new AtomicInteger();

        ProcessingResult first = transaction.execute(status -> service.processDelivery(identity, 1, 0, () -> {
            callbacks.incrementAndGet();
            return new RecordTransactionService.ValidatedDelivery(accepted, null);
        }));
        ProcessingResult duplicate = transaction.execute(status -> service.processDelivery(identity, 1, 0, () -> {
            callbacks.incrementAndGet();
            return new RecordTransactionService.ValidatedDelivery(accepted, null);
        }));

        assertEquals(ProcessingStatus.APPLIED, first.status());
        assertEquals(ProcessingStatus.DUPLICATE_DELIVERY, duplicate.status());
        assertEquals(1, callbacks.get());
        assertEquals(1, count("FACT_FEED_RECORD", messageId(accepted)));
        assertEquals(2, count("OUTCOME_LOG", messageId(accepted)));
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM OUTCOME_LOG WHERE MESSAGE_ID = ? "
                        + "AND OUTCOME = 'DUPLICATE_DELIVERY_IGNORED'", Integer.class, messageId(accepted)));
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM PROCESSED_MESSAGE "
                        + "WHERE IDENTITY_TYPE = 'DELIVERY_ID' AND IDENTITY_VALUE = ?", Integer.class,
                messageId(accepted)));
    }

    @Test
    void deliveryBatchCommitsTogetherAndDuplicateSkipsWork() {
        FeedRecordInput first = batchInput(input(false, "CREATE"), 0);
        FeedRecordInput second = batchInput(first, 1);
        MessageIdentity identity = MessageIdentity.deliveryId(messageId(first));
        Rejection rejection = new Rejection(FailureClass.VALIDATION, "SCHEMA_MISSING:common.status",
                "REJECT_VALIDATION");
        AtomicInteger callbacks = new AtomicInteger();

        var result = transaction.execute(status -> service.processDeliveryBatch(identity, 2, operations -> {
            callbacks.incrementAndGet();
            return List.of(operations.processRecord(first, rejection), operations.processRecord(second, rejection));
        }));
        var duplicate = transaction.execute(status -> service.processDeliveryBatch(identity, 2, operations -> {
            callbacks.incrementAndGet();
            throw new AssertionError("Duplicate batch must not run work.");
        }));

        assertNotNull(result);
        assertNotNull(duplicate);
        assertEquals(2, result.results().size());
        assertTrue(duplicate.duplicate());
        assertEquals(1, callbacks.get());
        assertEquals(2, count("FACT_FEED_RECORD", messageId(first)));
        assertEquals(2, count("HOSPITAL_CASE", messageId(first)));
        assertEquals(3, count("OUTCOME_LOG", messageId(first)));
    }

    @Test
    void deliveryBatchFailureRollsBackEarlierRecord() {
        FeedRecordInput first = batchInput(input(false, "CREATE"), 0);
        MessageIdentity identity = MessageIdentity.deliveryId(messageId(first));
        Rejection rejection = new Rejection(FailureClass.VALIDATION, "SCHEMA_MISSING:common.status",
                "REJECT_VALIDATION");

        assertThrows(IllegalStateException.class, () -> transaction.execute(status ->
                service.processDeliveryBatch(identity, 2, operations -> {
                    operations.processRecord(first, rejection);
                    throw new IllegalStateException("simulated failure");
                })));
        assertEquals(0, count("FACT_FEED_RECORD", messageId(first)));
        assertEquals(0, count("HOSPITAL_CASE", messageId(first)));
        assertEquals(0, count("OUTCOME_LOG", messageId(first)));
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM PROCESSED_MESSAGE WHERE IDENTITY_VALUE = ?",
                Integer.class, messageId(first)));
    }

    @Test
    void caughtRecordFailureStillRollsBackTheDeliveryBatch() {
        FeedRecordInput first = batchInput(input(false, "CREATE"), 0);
        FeedRecordInput second = batchInput(first, 1);
        MessageIdentity identity = MessageIdentity.deliveryId(messageId(first));
        Rejection rejection = new Rejection(FailureClass.VALIDATION, "SCHEMA_MISSING:common.status",
                "REJECT_VALIDATION");

        assertThrows(IllegalStateException.class, () -> transaction.execute(status ->
                service.processDeliveryBatch(identity, 2, operations -> {
                    operations.processRecord(first, rejection);
                    try {
                        operations.processRecord(first, rejection);
                    } catch (IllegalArgumentException ignored) {
                        return List.of(operations.processRecord(second, rejection));
                    }
                    throw new AssertionError("Repeated record index should fail.");
                })));
        assertEquals(0, count("FACT_FEED_RECORD", messageId(first)));
        assertEquals(0, count("HOSPITAL_CASE", messageId(first)));
        assertEquals(0, count("OUTCOME_LOG", messageId(first)));
    }

    @Test
    void deliveryBatchResumesAnIncompleteDelivery() {
        FeedRecordInput first = batchInput(input(false, "CREATE"), 0);
        FeedRecordInput second = batchInput(first, 1);
        MessageIdentity identity = MessageIdentity.deliveryId(messageId(first));
        Rejection rejection = new Rejection(FailureClass.VALIDATION, "SCHEMA_MISSING:common.status",
                "REJECT_VALIDATION");

        transaction.executeWithoutResult(status -> service.processRecord(identity, 2, first, rejection));
        var result = transaction.execute(status -> service.processDeliveryBatch(identity, 2, operations ->
                List.of(operations.processRecord(first, rejection), operations.processRecord(second, rejection))));

        assertNotNull(result);
        assertEquals(ProcessingStatus.RECORD_COMPLETE, result.results().get(0).status());
        assertEquals(ProcessingStatus.APPLIED, result.results().get(1).status());
        assertEquals(2, count("FACT_FEED_RECORD", messageId(first)));
        assertEquals(2, count("HOSPITAL_CASE", messageId(first)));
    }

    @Test
    void workflowBusinessRejectionPersistsFactOutcomeAndCase() {
        FeedRecordInput unknown = input(true, "UPDATE");
        ProcessingResult result = process(service, unknown, null);

        assertEquals("REJECT_BUSINESS_RULE", result.outcome());
        assertEquals("NO_OPEN_EVENT", result.reasonCode());
        assertNotNull(result.factKey());
        assertNotNull(result.caseId());
        assertEquals(1, count("FACT_FEED_RECORD", messageId(unknown)));
        assertEquals(1, count("OUTCOME_LOG", messageId(unknown)));
        assertEquals(1, count("HOSPITAL_CASE", messageId(unknown)));
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM CONTROL_EVENT WHERE EVENT_KEY = ?", Integer.class,
                unknown.record().path("common").path("eventKey").asText()));
    }

    @Test
    void envelopeValidationFailureWritesOnlyOutcomeAndProgress() {
        MessageIdentity identity = MessageIdentity.unparseable(("invalid " + UUID.randomUUID()).getBytes(StandardCharsets.UTF_8));
        EnvelopeFailure failure = new EnvelopeFailure(identity, "UNPARSEABLE", "ENV_NOT_JSON", "archive/raw.json",
                null, null, "sentinel.feed.alert", 0, 123L);
        int facts = jdbc.queryForObject("SELECT COUNT(*) FROM FACT_FEED_RECORD", Integer.class);
        int cases = jdbc.queryForObject("SELECT COUNT(*) FROM HOSPITAL_CASE", Integer.class);
        int outcomes = jdbc.queryForObject("SELECT COUNT(*) FROM OUTCOME_LOG", Integer.class);
        ProcessingResult first = transaction.execute(status -> service.processEnvelopeFailure(failure));
        ProcessingResult second = transaction.execute(status -> service.processEnvelopeFailure(failure));

        assertNotNull(first);
        assertNotNull(second);
        assertEquals("REJECT_ENVELOPE", first.outcome());
        assertNull(first.factKey());
        assertNull(first.caseId());
        assertEquals(ProcessingStatus.DUPLICATE_DELIVERY, second.status());
        assertEquals(facts, jdbc.queryForObject("SELECT COUNT(*) FROM FACT_FEED_RECORD", Integer.class));
        assertEquals(cases, jdbc.queryForObject("SELECT COUNT(*) FROM HOSPITAL_CASE", Integer.class));
        assertEquals(outcomes + 2, jdbc.queryForObject("SELECT COUNT(*) FROM OUTCOME_LOG", Integer.class));
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM PROCESSED_MESSAGE WHERE IDENTITY_TYPE = ? "
                + "AND IDENTITY_VALUE = ? AND IS_COMPLETE = ?", Integer.class,
                identity.type().name(), identity.value(), true));
    }

    @Test
    void transientEnvelopeAndOutboxCommitAndRollbackTogether() {
        MessageIdentity identity = MessageIdentity.unparseable(
                ("transient " + UUID.randomUUID()).getBytes(StandardCharsets.UTF_8));
        EnvelopeFailure failure = new EnvelopeFailure(identity, "UNPARSEABLE", "TRANSIENT_RETRIES_EXHAUSTED",
                "archive/raw.json", null, null, "sentinel.feed.alert", 0, 123L);
        DlqOutboxRepository outbox = new DlqOutboxRepository(jdbc);
        String key = "test:" + UUID.randomUUID() + ":-1";
        String payload = "{\"raw\":\"" + "a".repeat(8192) + "\"}";

        assertThrows(IllegalStateException.class, () -> transaction.execute(status -> {
            ProcessingResult result = service.processTransientEnvelopeFailure(failure);
            outbox.append(new DlqOutboxRepository.Entry(key, identity, -1, result.caseId(), payload));
            throw new IllegalStateException("rollback");
        }));
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM DLQ_OUTBOX WHERE SIDECAR_KEY = ?",
                Integer.class, key));
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM PROCESSED_MESSAGE "
                        + "WHERE IDENTITY_TYPE = ? AND IDENTITY_VALUE = ?", Integer.class,
                identity.type().name(), identity.value()));

        ProcessingResult result = transaction.execute(status -> {
            ProcessingResult stored = service.processTransientEnvelopeFailure(failure);
            outbox.append(new DlqOutboxRepository.Entry(key, identity, -1, stored.caseId(), payload));
            return stored;
        });
        assertNotNull(result);
        assertEquals(1, jdbc.queryForObject("SELECT COUNT(*) FROM HOSPITAL_CASE "
                        + "WHERE CASE_ID = ? AND FAILURE_CLASS = ? AND REASON_CODE = ?", Integer.class,
                result.caseId(), "TRANSIENT", "TRANSIENT_RETRIES_EXHAUSTED"));
        transaction.executeWithoutResult(status -> {
            List<DlqOutboxRepository.Entry> entries = outbox.lockPending(identity);
            assertEquals(1, entries.size());
            assertEquals(payload, entries.get(0).payload());
            outbox.markPublished(key);
        });
        transaction.executeWithoutResult(status -> assertTrue(outbox.lockPending(identity).isEmpty()));
        assertEquals(ProcessingStatus.DUPLICATE_DELIVERY,
                transaction.execute(status -> service.processTransientEnvelopeFailure(failure)).status());
    }

    @Test
    void outboxDispatchFailureRollsBackMarksAndRedeliveryRetriesPendingEntries() {
        MessageIdentity identity = MessageIdentity.unparseable(
                ("dispatch " + UUID.randomUUID()).getBytes(StandardCharsets.UTF_8));
        EnvelopeFailure failure = new EnvelopeFailure(identity, "UNPARSEABLE", "TRANSIENT_RETRIES_EXHAUSTED",
                "archive/raw.json", null, null, "sentinel.feed.alert", 0, 123L);
        DlqOutboxRepository outbox = new DlqOutboxRepository(jdbc);
        ProxyFactory factory = new ProxyFactory(new DlqOutboxDispatcher(outbox));
        factory.setProxyTargetClass(true);
        factory.addAdvice(new TransactionInterceptor(new DataSourceTransactionManager(dataSource),
                new AnnotationTransactionAttributeSource()));
        DlqOutboxDispatcher dispatcher = (DlqOutboxDispatcher) factory.getProxy();
        String firstKey = "test:" + UUID.randomUUID() + ":-1";
        String secondKey = "test:" + UUID.randomUUID() + ":0";

        transaction.executeWithoutResult(status -> {
            ProcessingResult result = service.processTransientEnvelopeFailure(failure);
            outbox.append(new DlqOutboxRepository.Entry(firstKey, identity, -1, result.caseId(), "{}"));
            outbox.append(new DlqOutboxRepository.Entry(secondKey, identity, 0, result.caseId(), "{}"));
        });
        List<String> sent = new java.util.ArrayList<>();
        assertThrows(IllegalStateException.class, () -> dispatcher.dispatch(identity, entry -> {
                    if (entry.key().equals(secondKey)) {
                        throw new IllegalStateException("broker unavailable");
                    }
                    sent.add(entry.key());
                }));
        assertEquals(List.of(firstKey), sent);
        assertEquals(2, transaction.execute(status -> outbox.lockPending(identity).size()).intValue());

        dispatcher.dispatch(identity, entry -> sent.add(entry.key()));
        assertEquals(List.of(firstKey, firstKey, secondKey), sent);
        assertEquals(0, transaction.execute(status -> outbox.lockPending(identity).size()).intValue());
    }

        @Test
        void resumedMultiRecordDeliveryDoesNotRepeatCommittedOutcomesOrCases() {
                FeedRecordInput first = input(false, "CREATE");
                ((ObjectNode) first.header()).put("recordCount", 2);
                FeedRecordInput originalSecond = input(false, "CREATE");
                ObjectNode header = originalSecond.header().deepCopy();
                header.put("messageId", messageId(first));
                header.put("recordCount", 2);
                FeedRecordInput second = new FeedRecordInput(header, originalSecond.record(), 1, 0, false, false, null,
                                originalSecond.receivedAt(), originalSecond.topic(), originalSecond.partition(), originalSecond.offset(),
                                originalSecond.rawFilePath());
                MessageIdentity identity = MessageIdentity.deliveryId(messageId(first));
                Rejection rejection = new Rejection(FailureClass.REFERENTIAL, "UNKNOWN_UID:strategyOwnerUid", "REFERENTIAL_WAIT");
                transaction.executeWithoutResult(status -> service.processRecord(identity, 2, first, rejection));

                assertThrows(IllegalStateException.class, () -> transaction.execute(status -> {
                        service.processRecord(identity, 2, second, rejection);
                        throw new IllegalStateException("simulated crash before commit");
                }));
                assertEquals(1, count("OUTCOME_LOG", messageId(first)));
                assertEquals(1, count("HOSPITAL_CASE", messageId(first)));
                ProcessingResult skipped = transaction.execute(status -> service.processRecord(identity, 2, first, rejection));
                assertNotNull(skipped);
                assertEquals(ProcessingStatus.RECORD_COMPLETE, skipped.status());
                transaction.executeWithoutResult(status -> service.processRecord(identity, 2, second, rejection));
                assertEquals(2, count("OUTCOME_LOG", messageId(first)));
                assertEquals(2, count("HOSPITAL_CASE", messageId(first)));
                assertEquals(2, count("FACT_FEED_RECORD", messageId(first)));
                assertEquals(2, jdbc.queryForObject("SELECT COUNT(*) FROM HOSPITAL_CASE_EVENT WHERE CASE_ID IN "
                                + "(SELECT CASE_ID FROM HOSPITAL_CASE WHERE MESSAGE_ID = ?)", Integer.class, messageId(first)));
        }

        @Test
        void rejectsRecordCountMismatchBeforeWriting() {
                FeedRecordInput input = input(false, "CREATE");
                Rejection rejection = new Rejection(FailureClass.REFERENTIAL, "UNKNOWN_UID:strategyOwnerUid", "REFERENTIAL_WAIT");

                assertThrows(IllegalArgumentException.class, () -> transaction.execute(status -> service.processRecord(
                                MessageIdentity.deliveryId(messageId(input)), 2, input, rejection)));

                assertEquals(0, count("OUTCOME_LOG", messageId(input)));
                assertEquals(0, count("FACT_FEED_RECORD", messageId(input)));
                assertEquals(0, count("HOSPITAL_CASE", messageId(input)));
        }

    @Test
    void caseConstraintFailureRollsBackFactOutcomeAndProgress() {
        String failureReason = "P4_CASE_" + UUID.randomUUID().toString().replace("-", "");
        String constraint = "CK_P4_CASE_" + failureReason.substring(failureReason.length() - 8);
        jdbc.execute("ALTER TABLE HOSPITAL_CASE ADD CONSTRAINT " + constraint
                + " CHECK (REASON_CODE <> '" + failureReason + "')");
        FeedRecordInput rejected = input(false, "CREATE");
        Rejection rejection = new Rejection(FailureClass.VALIDATION, failureReason, "REJECT_VALIDATION");

        assertThrows(DataAccessException.class, () -> process(service, rejected, rejection));

        assertEquals(0, count("FACT_FEED_RECORD", messageId(rejected)));
        assertEquals(0, count("OUTCOME_LOG", messageId(rejected)));
        assertEquals(0, count("HOSPITAL_CASE", messageId(rejected)));
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM PROCESSED_MESSAGE WHERE IDENTITY_VALUE = ?",
                Integer.class, messageId(rejected)));
    }

    @Test
    void springTransactionProxyCommitsAndRollsBackAsDeclared() {
        ProxyFactory factory = new ProxyFactory(service);
        factory.setProxyTargetClass(true);
        factory.addAdvice(new TransactionInterceptor(new DataSourceTransactionManager(dataSource),
                new AnnotationTransactionAttributeSource()));
        RecordTransactionService proxied = (RecordTransactionService) factory.getProxy();
        FeedRecordInput accepted = input(true, "CREATE");

        ProcessingResult result = proxied.processRecord(MessageIdentity.deliveryId(messageId(accepted)), 1, accepted, null);
        assertEquals("ACCEPTED_CREATE", result.outcome());
        assertEquals(1, count("OUTCOME_LOG", messageId(accepted)));

        String failureReason = "P4_PROXY_" + UUID.randomUUID().toString().replace("-", "");
        String constraint = "CK_P4_PROXY_" + failureReason.substring(failureReason.length() - 8);
        jdbc.execute("ALTER TABLE HOSPITAL_CASE ADD CONSTRAINT " + constraint
                + " CHECK (REASON_CODE <> '" + failureReason + "')");
        FeedRecordInput rejected = input(false, "CREATE");
        Rejection rejection = new Rejection(FailureClass.VALIDATION, failureReason, "REJECT_VALIDATION");

        assertThrows(DataAccessException.class, () -> proxied.processRecord(
                MessageIdentity.deliveryId(messageId(rejected)), 1, rejected, rejection));
        assertEquals(0, count("FACT_FEED_RECORD", messageId(rejected)));
        assertEquals(0, count("OUTCOME_LOG", messageId(rejected)));
        assertEquals(0, count("HOSPITAL_CASE", messageId(rejected)));
    }

    @Test
    void recoverableExtraFailureCommitsFactAndOutcome() {
        String sentinel = "P4_EXTRA_" + UUID.randomUUID().toString().replace("-", "");
        String constraint = "CK_P4_EXTRA_" + sentinel.substring(sentinel.length() - 8);
        jdbc.execute("ALTER TABLE FACT_EXTRA_FIELD ADD CONSTRAINT " + constraint
                + " CHECK (VALUE_STR IS NULL OR VALUE_STR <> '" + sentinel + "')");
        FeedRecordInput accepted = input(true, "CREATE");
        ((ObjectNode) accepted.record().path("extra")).put("phase4Failure", sentinel);

        ProcessingResult result = process(service, accepted, null);

        assertEquals("ACCEPTED_CREATE", result.outcome());
        assertEquals(1, count("FACT_FEED_RECORD", messageId(accepted)));
        assertEquals(1, count("OUTCOME_LOG", messageId(accepted)));
        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM FACT_EXTRA_FIELD WHERE FACT_KEY = ?", Integer.class,
                result.factKey()));
    }

        @Test
        void unsupportedExtraSavepointsDoNotBlockMainRecord() {
                FeedRecordInput accepted = input(true, "CREATE");
                JdbcTemplate failingJdbc = failingSavepoint(new SQLFeatureNotSupportedException("savepoints unavailable"));
                RecordTransactionService failingService = service(new FeedRecordWriter(failingJdbc, new DefaultResourceLoader()));

                ProcessingResult result = process(failingService, accepted, null);

                assertEquals("ACCEPTED_CREATE", result.outcome());
                assertEquals(1, count("FACT_FEED_RECORD", messageId(accepted)));
                assertEquals(1, count("OUTCOME_LOG", messageId(accepted)));
                assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM FACT_EXTRA_FIELD WHERE FACT_KEY = ?", Integer.class,
                                result.factKey()));
        }

    @Test
    void connectionFatalSavepointFailureIsRetryableAndRollsBackEverything() {
        FeedRecordInput accepted = input(true, "CREATE");
                JdbcTemplate failingJdbc = failingSavepoint(new SQLTransientConnectionException("simulated connection failure", "08006"));
                FeedRecordWriter failingWriter = new FeedRecordWriter(failingJdbc, new DefaultResourceLoader());
                RecordTransactionService failingService = service(failingWriter);

                assertThrows(RecordTransactionService.RecordPersistenceUnavailableException.class,
                                () -> process(failingService, accepted, null));

                assertEquals(0, count("FACT_FEED_RECORD", messageId(accepted)));
                assertEquals(0, count("OUTCOME_LOG", messageId(accepted)));
                assertEquals(0, count("HOSPITAL_CASE", messageId(accepted)));
                assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM CONTROL_EVENT WHERE EVENT_KEY = ?", Integer.class,
                                accepted.record().path("common").path("eventKey").asText()));
                assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM PROCESSED_MESSAGE WHERE IDENTITY_VALUE = ?",
                                Integer.class, messageId(accepted)));
        }

                    @Test
                    void connectionFatalExtraInsertFailureIsRetryableAndRollsBackEverything() {
                        FeedRecordInput accepted = input(true, "CREATE");
                        JdbcTemplate failingJdbc = new JdbcTemplate(dataSource) {
                            @Override
                                public int update(String sql, Object[] arguments, int[] types)
                                    throws DataAccessException {
                                        if (sql.toUpperCase(Locale.ROOT).contains("FACT_EXTRA_FIELD")) {
                                    throw new DataAccessResourceFailureException("simulated connection failure during extra insert",
                                            new SQLTransientConnectionException("connection lost", "08006"));
                                }
                                        return super.update(sql, arguments, types);
                            }
                        };
                        RecordTransactionService failingService = service(new FeedRecordWriter(failingJdbc, new DefaultResourceLoader()));

                        assertThrows(RecordTransactionService.RecordPersistenceUnavailableException.class,
                                () -> process(failingService, accepted, null));

                        assertEquals(0, count("FACT_FEED_RECORD", messageId(accepted)));
                        assertEquals(0, count("OUTCOME_LOG", messageId(accepted)));
                        assertEquals(0, count("HOSPITAL_CASE", messageId(accepted)));
                        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM CONTROL_EVENT WHERE EVENT_KEY = ?", Integer.class,
                                accepted.record().path("common").path("eventKey").asText()));
                        assertEquals(0, jdbc.queryForObject("SELECT COUNT(*) FROM PROCESSED_MESSAGE WHERE IDENTITY_VALUE = ?",
                                Integer.class, messageId(accepted)));
                    }

        private static JdbcTemplate failingSavepoint(SQLException failure) {
                return new JdbcTemplate(dataSource) {
            @Override
            public <T> T execute(ConnectionCallback<T> action) throws DataAccessException {
                return super.execute((ConnectionCallback<T>) connection -> action.doInConnection((Connection) Proxy.newProxyInstance(
                        Connection.class.getClassLoader(), new Class<?>[] {Connection.class}, (proxy, method, args) -> {
                            if (method.getName().equals("setSavepoint")) {
                                                                throw failure;
                            }
                            try {
                                return method.invoke(connection, args);
                            } catch (InvocationTargetException exception) {
                                throw exception.getCause();
                            }
                        })));
            }
        };
    }

    private static RecordTransactionService service(FeedRecordWriter writer) {
        DefaultResourceLoader resources = new DefaultResourceLoader();
        return new RecordTransactionService(new MessageProgressStore(jdbc), new WorkflowEngine(jdbc, writer), writer,
                new OutcomeRepository(jdbc, resources), new HospitalCaseRepository(jdbc, resources));
    }

    private static ProcessingResult process(RecordTransactionService target, FeedRecordInput input, Rejection rejection) {
        ProcessingResult result = transaction.execute(status -> target.processRecord(
                MessageIdentity.deliveryId(messageId(input)), 1, input, rejection));
        assertNotNull(result);
        return result;
    }

    private static FeedRecordInput input(boolean accepted, String action) {
        ObjectNode header = sample.path("header").deepCopy();
        header.put("messageId", "PHASE4-" + UUID.randomUUID());
        header.put("recordCount", 1);
        ObjectNode record = sample.path("records").get(0).deepCopy();
        ObjectNode common = (ObjectNode) record.path("common");
        common.put("eventKey", "P4-" + UUID.randomUUID());
        common.put("action", action);
        return new FeedRecordInput(header, record, 0, 0, false, accepted, null,
                OffsetDateTime.now(ZoneOffset.UTC), "sentinel.feed.breach", 0, 1L, "archive/phase4.json");
    }

    private static FeedRecordInput batchInput(FeedRecordInput source, int index) {
        ObjectNode header = source.header().deepCopy();
        header.put("recordCount", 2);
        ObjectNode record = source.record().deepCopy();
        ((ObjectNode) record.path("common")).put("eventKey", "P4-" + UUID.randomUUID());
        return new FeedRecordInput(header, record, index, 0, false, false, null, source.receivedAt(),
                source.topic(), source.partition(), source.offset(), source.rawFilePath());
    }

    private static String messageId(FeedRecordInput input) {
        return input.header().path("messageId").asText();
    }

    private static int count(String table, String messageId) {
        Integer count = jdbc.queryForObject("SELECT COUNT(*) FROM " + table + " WHERE MESSAGE_ID = ?", Integer.class, messageId);
        return count == null ? 0 : count;
    }
}