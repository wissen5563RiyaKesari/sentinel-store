package com.meridian.sentinel.store.transaction;

import java.util.Objects;
import java.util.function.Consumer;

import com.meridian.sentinel.store.workflow.MessageIdentity;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class DlqOutboxDispatcher {
    private final DlqOutboxRepository outbox;

    public DlqOutboxDispatcher(DlqOutboxRepository outbox) {
        this.outbox = Objects.requireNonNull(outbox, "outbox");
    }

    @Transactional(rollbackFor = Exception.class)
    public void dispatch(MessageIdentity identity, Consumer<DlqOutboxRepository.Entry> publisher) {
        Objects.requireNonNull(identity, "identity");
        Objects.requireNonNull(publisher, "publisher");
        for (DlqOutboxRepository.Entry entry : outbox.lockPending(identity)) {
            publisher.accept(entry);
            outbox.markPublished(entry.key());
        }
    }
}
