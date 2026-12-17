package com.meridian.sentinel.store.transaction;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.meridian.sentinel.store.workflow.MessageIdentity;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionSynchronizationManager;

class DlqOutboxRepositoryTest {
    @Test
    void requiresCallerTransactionAndRejectsAnInvalidEnvelopeIndex() {
        DlqOutboxRepository repository = new DlqOutboxRepository(mock(JdbcTemplate.class));
        MessageIdentity identity = MessageIdentity.deliveryId("message");
        var entry = new DlqOutboxRepository.Entry("topic:0:1:0", identity, 0, "case", "{}");

        assertThrows(IllegalStateException.class, () -> repository.append(entry));
        assertThrows(IllegalStateException.class, () -> repository.lockPending(identity));
        assertThrows(IllegalStateException.class, () -> repository.markPublished(entry.key()));
        assertThrows(IllegalArgumentException.class,
                () -> new DlqOutboxRepository.Entry("key", identity, -2, "case", "{}"));
    }

    @Test
    void persistsWithinCallerTransactionAndRejectsMissingPublishedUpdate() {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        DlqOutboxRepository repository = new DlqOutboxRepository(jdbc);
        var entry = new DlqOutboxRepository.Entry(
                "topic:0:1:-1", MessageIdentity.unparseable(new byte[] {1}), -1, "case", "{}");
        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            repository.append(entry);
            verify(jdbc).update(anyString(), eq(entry.key()), eq("RAW_SHA256"), eq(entry.identity().value()),
                    eq(-1), eq("case"), eq("{}"), eq(false));
            when(jdbc.update(anyString(), eq(true), eq(entry.key()), eq(false))).thenReturn(0);
            assertThrows(IllegalStateException.class, () -> repository.markPublished(entry.key()));
            when(jdbc.update(anyString(), eq(true), eq(entry.key()), eq(false))).thenReturn(1);
            repository.markPublished(entry.key());
        } finally {
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
    }
}
