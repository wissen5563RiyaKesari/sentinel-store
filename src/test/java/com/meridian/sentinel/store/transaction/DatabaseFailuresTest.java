package com.meridian.sentinel.store.transaction;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLTransientConnectionException;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.meridian.sentinel.store.feed.FeedRecordInput;
import com.meridian.sentinel.store.feed.FeedRecordWriter;
import com.meridian.sentinel.store.transaction.HospitalCaseRepository.FailureClass;
import com.meridian.sentinel.store.transaction.RecordTransactionService.Rejection;
import com.meridian.sentinel.store.workflow.MessageProgressStore;
import com.meridian.sentinel.store.workflow.MessageIdentity;
import com.meridian.sentinel.store.workflow.WorkflowEngine;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.transaction.support.TransactionSynchronizationManager;

class DatabaseFailuresTest {
    @Test
    void identifiesConnectionFailureStatesAndNestedSqlExceptions() {
        assertTrue(DatabaseFailures.isConnectionFailure(new SQLTransientConnectionException("lost", "08006")));
        assertTrue(DatabaseFailures.isConnectionFailure(new SQLException("shutdown", "57P01")));
        assertTrue(DatabaseFailures.isConnectionFailure(new SQLException("oracle network", null, 17002)));
        SQLException batch = new SQLException("batch", "HY000");
        batch.setNextException(new SQLException("connection lost", "08006"));
        assertTrue(DatabaseFailures.isConnectionFailure(batch));
        assertTrue(DatabaseFailures.isConnectionFailure(new DataAccessResourceFailureException("unavailable")));
    }

    @Test
    void doesNotMisclassifyConstraintOrUnsupportedSavepointFailures() {
        assertFalse(DatabaseFailures.isConnectionFailure(new SQLException("unique", "23505")));
        assertFalse(DatabaseFailures.isConnectionFailure(new SQLFeatureNotSupportedException("savepoint")));
    }

    @Test
    void rejectsInconsistentFailureContracts() {
        assertThrows(IllegalArgumentException.class,
                () -> new Rejection(FailureClass.VALIDATION, "SCHEMA_MISSING:common.status", "REFERENTIAL_WAIT"));
        assertThrows(IllegalArgumentException.class,
                () -> new Rejection(FailureClass.TRANSIENT, "RETRY_PENDING", "REJECT_TRANSIENT"));
    }

    @Test
    void transientEnvelopeFailureCreatesOneTransientCaseAndDeduplicates() {
        MessageProgressStore progress = mock(MessageProgressStore.class);
        OutcomeRepository outcomes = mock(OutcomeRepository.class);
        HospitalCaseRepository cases = mock(HospitalCaseRepository.class);
        RecordTransactionService service = new RecordTransactionService(
                progress, mock(WorkflowEngine.class), mock(FeedRecordWriter.class), outcomes, cases);
        MessageIdentity identity = MessageIdentity.unparseable(new byte[] {1, 2, 3});
        var failure = new RecordTransactionService.EnvelopeFailure(identity, "UNPARSEABLE",
                "TRANSIENT_RETRIES_EXHAUSTED", "archive", null, null, "sentinel.feed.alert", 0, 7L);
        when(progress.beginRecord(identity, 1, 0)).thenReturn(
                MessageProgressStore.RecordStatus.READY, MessageProgressStore.RecordStatus.MESSAGE_COMPLETE);

        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            var result = service.processTransientEnvelopeFailure(failure);
            var duplicate = service.processTransientEnvelopeFailure(failure);
            assertTrue(result.status() == RecordTransactionService.ProcessingStatus.APPLIED);
            assertTrue("REJECT_TRANSIENT".equals(result.outcome()));
            assertTrue(duplicate.status() == RecordTransactionService.ProcessingStatus.DUPLICATE_DELIVERY);
            var caseCaptor = ArgumentCaptor.forClass(HospitalCaseRepository.NewCase.class);
            verify(cases).open(caseCaptor.capture());
            assertTrue(caseCaptor.getValue().failureClass() == FailureClass.TRANSIENT);
            assertTrue("TRANSIENT_RETRIES_EXHAUSTED".equals(caseCaptor.getValue().reasonCode()));
            verify(progress).finishRecord(identity, 1, 0);
            assertThrows(IllegalArgumentException.class, () -> service.processTransientEnvelopeFailure(
                    new RecordTransactionService.EnvelopeFailure(identity, "UNPARSEABLE", "ENV_NOT_JSON",
                            "archive", null, null, "sentinel.feed.alert", 0, 7L)));
        } finally {
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
    }

    @Test
    void processDeliverySkipsValidationForACompletedDelivery() {
        MessageProgressStore progress = mock(MessageProgressStore.class);
        WorkflowEngine workflow = mock(WorkflowEngine.class);
        FeedRecordWriter writer = mock(FeedRecordWriter.class);
        OutcomeRepository outcomes = mock(OutcomeRepository.class);
        HospitalCaseRepository cases = mock(HospitalCaseRepository.class);
        RecordTransactionService service = new RecordTransactionService(progress, workflow, writer, outcomes, cases);
        org.mockito.Mockito.when(progress.beginRecord(org.mockito.ArgumentMatchers.any(),
                org.mockito.ArgumentMatchers.eq(1), org.mockito.ArgumentMatchers.eq(0)))
                .thenReturn(MessageProgressStore.RecordStatus.MESSAGE_COMPLETE);
        AtomicInteger callbacks = new AtomicInteger();

        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            RecordTransactionService.ProcessingResult result = service.processDelivery(
                    com.meridian.sentinel.store.workflow.MessageIdentity.deliveryId("duplicate"), 1, 0,
                    () -> {
                        callbacks.incrementAndGet();
                        throw new AssertionError("Validation callback must be skipped for a duplicate delivery.");
                    });
            assertTrue(callbacks.get() == 0);
            assertTrue(result.status() == RecordTransactionService.ProcessingStatus.DUPLICATE_DELIVERY);
        } finally {
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
    }

    @Test
    void deliveryBatchSkipsWorkForACompletedDelivery() {
        MessageProgressStore progress = mock(MessageProgressStore.class);
        RecordTransactionService service = service(progress, mock(FeedRecordWriter.class));
        MessageIdentity identity = MessageIdentity.deliveryId("duplicate");
        when(progress.beginRecord(identity, 2, 0)).thenReturn(MessageProgressStore.RecordStatus.MESSAGE_COMPLETE);

        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            var result = service.processDeliveryBatch(identity, 2, operations -> {
                throw new AssertionError("Completed delivery must not invoke work.");
            });
            assertTrue(result.duplicate());
            assertTrue(result.results().isEmpty());
        } finally {
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
    }

    @Test
    void deliveryBatchRequiresAllRecordsInOrder() {
        MessageProgressStore progress = mock(MessageProgressStore.class);
        FeedRecordWriter writer = mock(FeedRecordWriter.class);
        RecordTransactionService service = service(progress, writer);
        MessageIdentity identity = MessageIdentity.deliveryId("batch");
        when(progress.beginRecord(org.mockito.ArgumentMatchers.eq(identity), org.mockito.ArgumentMatchers.eq(2),
                org.mockito.ArgumentMatchers.anyInt())).thenReturn(MessageProgressStore.RecordStatus.READY);
        when(writer.write(org.mockito.ArgumentMatchers.any())).thenReturn(1L);
        Rejection rejection = new Rejection(FailureClass.VALIDATION, "SCHEMA_MISSING:common.status",
                "REJECT_VALIDATION");

        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            var result = service.processDeliveryBatch(identity, 2, operations -> List.of(
                    operations.processRecord(input(0), rejection),
                    operations.processRecord(input(1), rejection)));
            assertFalse(result.duplicate());
            assertTrue(result.results().size() == 2);
            assertThrows(IllegalArgumentException.class, () -> service.processDeliveryBatch(identity, 2,
                    operations -> List.of(operations.processRecord(input(1), rejection))));
            assertThrows(IllegalStateException.class, () -> service.processDeliveryBatch(identity, 2,
                    operations -> List.of(operations.processRecord(input(0), rejection))));
            assertThrows(IllegalStateException.class, () -> service.processDeliveryBatch(identity, 2, operations -> {
                try {
                    operations.processRecord(input(1), rejection);
                } catch (IllegalArgumentException ignored) {
                    return List.of();
                }
                throw new AssertionError("Out-of-order record should have failed.");
            }));
        } finally {
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
    }

    private static RecordTransactionService service(MessageProgressStore progress, FeedRecordWriter writer) {
        return new RecordTransactionService(progress, mock(WorkflowEngine.class), writer,
                mock(OutcomeRepository.class), mock(HospitalCaseRepository.class));
    }

    private static FeedRecordInput input(int index) {
        ObjectNode header = JsonNodeFactory.instance.objectNode();
        header.put("messageId", "batch");
        header.put("recordCount", 2);
        ObjectNode record = JsonNodeFactory.instance.objectNode();
        record.putObject("common").put("eventKey", "event-" + index);
        return new FeedRecordInput(header, record, index, 0, false, false, null, OffsetDateTime.now(),
                "sentinel.feed.sign", 0, 0L, "archive");
    }

    @Test
    void coordinatorRequiresTransactionWhenInvokedWithoutSpringProxy() {
        MessageProgressStore progress = mock(MessageProgressStore.class);
        WorkflowEngine workflow = mock(WorkflowEngine.class);
        FeedRecordWriter writer = mock(FeedRecordWriter.class);
        OutcomeRepository outcomes = mock(OutcomeRepository.class);
        HospitalCaseRepository cases = mock(HospitalCaseRepository.class);
        RecordTransactionService service = new RecordTransactionService(progress, workflow, writer, outcomes, cases);

        assertThrows(IllegalStateException.class, () -> service.processRecord(null, 1, null, null));
        assertThrows(IllegalStateException.class, () -> service.processEnvelopeFailure(null));
        verifyNoInteractions(progress, workflow, writer, outcomes, cases);
    }
}