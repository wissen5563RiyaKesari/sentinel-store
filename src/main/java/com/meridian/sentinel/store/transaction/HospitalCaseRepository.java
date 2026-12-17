package com.meridian.sentinel.store.transaction;

import java.sql.Timestamp;
import java.time.OffsetDateTime;

import org.springframework.core.io.ResourceLoader;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class HospitalCaseRepository {
    private final JdbcTemplate jdbc;
    private final String insertCaseSql;
    private final String insertEventSql;

    public HospitalCaseRepository(JdbcTemplate jdbc, ResourceLoader resources) {
        this.jdbc = jdbc;
        this.insertCaseSql = OutcomeRepository.readSql(resources, "classpath:sql/hospital/insert-case.sql");
        this.insertEventSql = OutcomeRepository.readSql(resources, "classpath:sql/hospital/insert-event.sql");
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void open(NewCase entry) {
        OutcomeRepository.requireTransaction();
        Timestamp created = Timestamp.from(entry.createdAt().toInstant());
        jdbc.update(insertCaseSql, entry.caseId(), entry.factKey(), entry.messageId(), entry.recordIndex(),
            entry.eventKey(), entry.failureClass().name(), entry.reasonCode(), entry.sourceSystem(), entry.workflowCode(), "NEW",
                entry.failureClass() == FailureClass.REFERENTIAL, entry.rawFilePath(), entry.topic(),
                entry.partition(), entry.offset(), created);
        jdbc.update(insertEventSql, entry.caseId(), "SYSTEM", created, "OPENED", null, "NEW");
    }

    public enum FailureClass {
        VALIDATION, BUSINESS_RULE, REFERENTIAL, TRANSIENT
    }

        public record NewCase(String caseId, Long factKey, String messageId, Integer recordIndex, String eventKey,
            FailureClass failureClass, String reasonCode, String sourceSystem, String workflowCode, String rawFilePath,
            String topic, Integer partition, Long offset, OffsetDateTime createdAt) {
        public NewCase {
            if (caseId == null || caseId.isBlank() || messageId == null || messageId.isBlank()
                    || failureClass == null || reasonCode == null || reasonCode.isBlank() || createdAt == null) {
                throw new IllegalArgumentException("Case ID, message ID, failure class, reason and timestamp are required.");
            }
        }
    }
}