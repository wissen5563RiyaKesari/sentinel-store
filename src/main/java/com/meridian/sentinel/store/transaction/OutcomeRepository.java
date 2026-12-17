package com.meridian.sentinel.store.transaction;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.OffsetDateTime;

import org.springframework.core.io.ResourceLoader;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronizationManager;

@Repository
public class OutcomeRepository {
    private final JdbcTemplate jdbc;
    private final String insertSql;

    public OutcomeRepository(JdbcTemplate jdbc, ResourceLoader resources) {
        this.jdbc = jdbc;
        this.insertSql = readSql(resources, "classpath:sql/outcome/insert.sql");
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void append(OutcomeEntry entry) {
        requireTransaction();
        jdbc.update(insertSql, entry.messageId(), entry.recordIndex(), entry.eventKey(), entry.factKey(),
                entry.outcome(), entry.reasonCode(), entry.sourceSystem(), entry.workflowCode(), entry.topic(),
                entry.partition(), entry.offset(), Timestamp.from(entry.createdAt().toInstant()));
    }

    static void requireTransaction() {
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("A caller-owned database transaction is required.");
        }
    }

    static String readSql(ResourceLoader resources, String location) {
        try (var stream = resources.getResource(location).getInputStream()) {
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException exception) {
            throw new UncheckedIOException("Unable to read SQL resource " + location, exception);
        }
    }

    public record OutcomeEntry(String messageId, Integer recordIndex, String eventKey, Long factKey,
            String outcome, String reasonCode, String sourceSystem, String workflowCode, String topic,
            Integer partition, Long offset, OffsetDateTime createdAt) {
        public OutcomeEntry {
            if (messageId == null || messageId.isBlank() || outcome == null || outcome.isBlank() || createdAt == null) {
                throw new IllegalArgumentException("Outcome message ID, outcome and creation timestamp are required.");
            }
        }
    }
}