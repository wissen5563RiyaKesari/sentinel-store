package com.meridian.sentinel.store.workflow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionSynchronizationManager;

class MessageIdentityTest {
    @Test
    void hashesRawBytesDeterministicallyInASeparateNamespace() {
        MessageIdentity raw = MessageIdentity.unparseable("abc".getBytes(StandardCharsets.UTF_8));

        assertEquals("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad", raw.value());
        assertEquals(raw, MessageIdentity.unparseable("abc".getBytes(StandardCharsets.UTF_8)));
        assertNotEquals(raw, MessageIdentity.deliveryId(raw.value()));
    }

    @Test
    void rejectsUnrepresentableOrMalformedIdentities() {
        assertThrows(IllegalArgumentException.class, () -> MessageIdentity.deliveryId(""));
        assertThrows(IllegalArgumentException.class, () -> MessageIdentity.deliveryId("X".repeat(101)));
        assertThrows(IllegalArgumentException.class, () -> MessageIdentity.unparseable(null));
        assertThrows(IllegalArgumentException.class,
                () -> new MessageIdentity(MessageIdentity.Type.RAW_SHA256, "not-a-sha256-digest"));
    }

    @Test
    void progressRequiresCallerTransaction() {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        MessageProgressStore progress = new MessageProgressStore(jdbc);

        assertThrows(IllegalStateException.class,
                () -> progress.beginRecord(MessageIdentity.deliveryId("message"), 1, 0));
        assertThrows(IllegalStateException.class,
                () -> progress.finishRecord(MessageIdentity.deliveryId("message"), 1, 0));
        verifyNoInteractions(jdbc);
    }

    @Test
    void progressRejectsInvalidCountsAndRawMessageIndexesBeforeDatabaseAccess() {
        JdbcTemplate jdbc = mock(JdbcTemplate.class);
        MessageProgressStore progress = new MessageProgressStore(jdbc);
        MessageIdentity delivery = MessageIdentity.deliveryId("message");
        MessageIdentity raw = MessageIdentity.unparseable("invalid".getBytes(StandardCharsets.UTF_8));
        TransactionSynchronizationManager.setActualTransactionActive(true);
        try {
            assertThrows(IllegalArgumentException.class, () -> progress.beginRecord(delivery, 0, 0));
            assertThrows(IllegalArgumentException.class, () -> progress.beginRecord(delivery, 2, 2));
            assertThrows(IllegalArgumentException.class, () -> progress.beginRecord(raw, 2, 0));
            verifyNoInteractions(jdbc);
        } finally {
            TransactionSynchronizationManager.setActualTransactionActive(false);
        }
    }
}