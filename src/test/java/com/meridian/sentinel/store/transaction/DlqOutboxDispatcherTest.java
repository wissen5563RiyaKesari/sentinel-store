package com.meridian.sentinel.store.transaction;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.function.Consumer;

import com.meridian.sentinel.store.workflow.MessageIdentity;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

class DlqOutboxDispatcherTest {
    private final DlqOutboxRepository outbox = mock(DlqOutboxRepository.class);
    private final DlqOutboxDispatcher dispatcher = new DlqOutboxDispatcher(outbox);
    private final MessageIdentity identity = MessageIdentity.deliveryId("delivery-1");

    @Test
    void publishesEachLockedEntryBeforeMarkingItPublished() {
        var first = new DlqOutboxRepository.Entry("topic:0:1:0", identity, 0, "case-1", "{}");
        var second = new DlqOutboxRepository.Entry("topic:0:1:1", identity, 1, "case-2", "{}");
        when(outbox.lockPending(identity)).thenReturn(List.of(first, second));
        @SuppressWarnings("unchecked")
        Consumer<DlqOutboxRepository.Entry> publisher = mock(Consumer.class);

        dispatcher.dispatch(identity, publisher);

        InOrder order = inOrder(outbox, publisher);
        order.verify(outbox).lockPending(identity);
        order.verify(publisher).accept(first);
        order.verify(outbox).markPublished(first.key());
        order.verify(publisher).accept(second);
        order.verify(outbox).markPublished(second.key());
    }

    @Test
    void publicationFailurePropagatesWithoutMarkingFailedOrLaterEntries() {
        var first = new DlqOutboxRepository.Entry("topic:0:1:0", identity, 0, "case-1", "{}");
        var second = new DlqOutboxRepository.Entry("topic:0:1:1", identity, 1, "case-2", "{}");
        when(outbox.lockPending(identity)).thenReturn(List.of(first, second));

        assertThrows(IllegalStateException.class, () -> dispatcher.dispatch(identity, entry -> {
            throw new IllegalStateException("broker unavailable");
        }));

        verify(outbox, never()).markPublished(first.key());
        verify(outbox, never()).markPublished(second.key());
    }
}
