package com.meridian.sentinel.store.workflow;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class MessageProgressStore {
    private final JdbcTemplate jdbc;

    public MessageProgressStore(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public RecordStatus beginRecord(MessageIdentity identity, int recordCount, int recordIndex) {
        UniqueInsert.requireTransaction();
        validate(identity, recordCount, recordIndex);
        MessageState state = lock(identity);
        if (state == null) {
            UniqueInsert.attempt(jdbc, () -> jdbc.update(
                    "INSERT INTO PROCESSED_MESSAGE (IDENTITY_TYPE, IDENTITY_VALUE, RECORD_COUNT, IS_COMPLETE) "
                            + "VALUES (?, ?, ?, ?)", identity.type().name(), identity.value(), recordCount, false));
            state = lock(identity);
        }
        checkState(state, recordCount);
        if (state.complete()) {
            return RecordStatus.MESSAGE_COMPLETE;
        }
        Integer completed = jdbc.queryForObject("SELECT COUNT(*) FROM PROCESSED_RECORD "
                        + "WHERE IDENTITY_TYPE = ? AND IDENTITY_VALUE = ? AND RECORD_INDEX = ?", Integer.class,
                identity.type().name(), identity.value(), recordIndex);
        return completed != null && completed > 0 ? RecordStatus.RECORD_COMPLETE : RecordStatus.READY;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void finishRecord(MessageIdentity identity, int recordCount, int recordIndex) {
        UniqueInsert.requireTransaction();
        validate(identity, recordCount, recordIndex);
        MessageState state = lock(identity);
        checkState(state, recordCount);
        if (state.complete()) {
            throw new IllegalStateException("The delivery is already complete.");
        }
        jdbc.update("INSERT INTO PROCESSED_RECORD (IDENTITY_TYPE, IDENTITY_VALUE, RECORD_INDEX) VALUES (?, ?, ?)",
                identity.type().name(), identity.value(), recordIndex);
        Integer completed = jdbc.queryForObject("SELECT COUNT(*) FROM PROCESSED_RECORD "
                        + "WHERE IDENTITY_TYPE = ? AND IDENTITY_VALUE = ?", Integer.class,
                identity.type().name(), identity.value());
        if (completed != null && completed == recordCount) {
            int updated = jdbc.update("UPDATE PROCESSED_MESSAGE SET IS_COMPLETE = ? "
                            + "WHERE IDENTITY_TYPE = ? AND IDENTITY_VALUE = ? AND IS_COMPLETE = ?",
                    true, identity.type().name(), identity.value(), false);
            if (updated != 1) {
                throw new IllegalStateException("Could not mark the delivery complete.");
            }
        }
    }

    private MessageState lock(MessageIdentity identity) {
        return jdbc.query("SELECT RECORD_COUNT, IS_COMPLETE FROM PROCESSED_MESSAGE "
                        + "WHERE IDENTITY_TYPE = ? AND IDENTITY_VALUE = ? FOR UPDATE",
                result -> result.next() ? new MessageState(result.getInt("RECORD_COUNT"),
                        result.getBoolean("IS_COMPLETE")) : null,
                identity.type().name(), identity.value());
    }

    private void checkState(MessageState state, int expectedCount) {
        if (state == null) {
            throw new IllegalStateException("Delivery must be started before recording completion.");
        }
        if (state.recordCount() != expectedCount) {
            throw new IllegalArgumentException("Record count differs from the original delivery.");
        }
    }

    private void validate(MessageIdentity identity, int recordCount, int recordIndex) {
        if (identity == null || recordCount < 1 || recordIndex < 0 || recordIndex >= recordCount) {
            throw new IllegalArgumentException("Delivery identity, record count and index are invalid.");
        }
        if (identity.type() == MessageIdentity.Type.RAW_SHA256 && (recordCount != 1 || recordIndex != 0)) {
            throw new IllegalArgumentException("Unparseable messages must use one synthetic record.");
        }
    }

    private record MessageState(int recordCount, boolean complete) {
    }

    public enum RecordStatus {
        READY, RECORD_COMPLETE, MESSAGE_COMPLETE
    }
}