package com.meridian.sentinel.store.transaction;

import java.util.List;
import java.util.Objects;

import com.meridian.sentinel.store.workflow.MessageIdentity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class DlqOutboxRepository {
    private final JdbcTemplate jdbc;

    public DlqOutboxRepository(JdbcTemplate jdbc) {
        this.jdbc = Objects.requireNonNull(jdbc, "jdbc");
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void append(Entry entry) {
        OutcomeRepository.requireTransaction();
        Objects.requireNonNull(entry, "entry");
        jdbc.update("INSERT INTO DLQ_OUTBOX "
                        + "(SIDECAR_KEY, IDENTITY_TYPE, IDENTITY_VALUE, ITEM_INDEX, CASE_ID, PAYLOAD, PUBLISHED) "
                        + "VALUES (?, ?, ?, ?, ?, ?, ?)",
                entry.key(), entry.identity().type().name(), entry.identity().value(), entry.itemIndex(),
                entry.caseId(), entry.payload(), false);
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public List<Entry> lockPending(MessageIdentity identity) {
        OutcomeRepository.requireTransaction();
        Objects.requireNonNull(identity, "identity");
        return jdbc.query("SELECT SIDECAR_KEY, ITEM_INDEX, CASE_ID, PAYLOAD FROM DLQ_OUTBOX "
                        + "WHERE IDENTITY_TYPE = ? AND IDENTITY_VALUE = ? AND PUBLISHED = ? "
                        + "ORDER BY ITEM_INDEX FOR UPDATE",
                (result, row) -> new Entry(result.getString("SIDECAR_KEY"), identity,
                        result.getInt("ITEM_INDEX"), result.getString("CASE_ID"), result.getString("PAYLOAD")),
                identity.type().name(), identity.value(), false);
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void markPublished(String key) {
        OutcomeRepository.requireTransaction();
        if (key == null || key.isBlank()) {
            throw new IllegalArgumentException("Sidecar key is required.");
        }
        int updated = jdbc.update("UPDATE DLQ_OUTBOX SET PUBLISHED = ? WHERE SIDECAR_KEY = ? AND PUBLISHED = ?",
                true, key, false);
        if (updated != 1) {
            throw new IllegalStateException("The locked pending sidecar could not be marked published.");
        }
    }

    public record Entry(String key, MessageIdentity identity, int itemIndex, String caseId, String payload) {
        public Entry {
            if (key == null || key.isBlank() || key.length() > 320 || identity == null
                    || itemIndex < -1 || caseId == null || caseId.isBlank()
                    || caseId.length() > 36 || payload == null || payload.isBlank()) {
                throw new IllegalArgumentException("A sidecar key, identity, index, case and payload are required.");
            }
        }
    }
}
