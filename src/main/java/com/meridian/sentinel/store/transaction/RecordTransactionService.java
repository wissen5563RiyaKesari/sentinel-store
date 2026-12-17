package com.meridian.sentinel.store.transaction;

import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

import com.fasterxml.jackson.databind.JsonNode;
import com.meridian.sentinel.store.feed.FeedRecordInput;
import com.meridian.sentinel.store.feed.FeedRecordWriter;
import com.meridian.sentinel.store.transaction.HospitalCaseRepository.FailureClass;
import com.meridian.sentinel.store.transaction.HospitalCaseRepository.NewCase;
import com.meridian.sentinel.store.transaction.OutcomeRepository.OutcomeEntry;
import com.meridian.sentinel.store.workflow.MessageIdentity;
import com.meridian.sentinel.store.workflow.MessageProgressStore;
import com.meridian.sentinel.store.workflow.WorkflowEngine;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class RecordTransactionService {
    private final MessageProgressStore progress;
    private final WorkflowEngine workflow;
    private final FeedRecordWriter writer;
    private final OutcomeRepository outcomes;
    private final HospitalCaseRepository cases;

    public RecordTransactionService(MessageProgressStore progress, WorkflowEngine workflow, FeedRecordWriter writer,
            OutcomeRepository outcomes, HospitalCaseRepository cases) {
        this.progress = progress;
        this.workflow = workflow;
        this.writer = writer;
        this.outcomes = outcomes;
        this.cases = cases;
    }

    @Transactional(rollbackFor = Exception.class)
    public DeliveryResult processDeliveryBatch(MessageIdentity identity, int recordCount, DeliveryWork work) {
        OutcomeRepository.requireTransaction();
        if (identity == null || identity.type() != MessageIdentity.Type.DELIVERY_ID || work == null) {
            throw new IllegalArgumentException("Delivery identity and work are required.");
        }
        try {
            MessageProgressStore.RecordStatus status = progress.beginRecord(identity, recordCount, 0);
            if (status == MessageProgressStore.RecordStatus.MESSAGE_COMPLETE) {
                appendOutcome(identity.value(), null, null, null, "DUPLICATE_DELIVERY_IGNORED", null,
                        null, null, null, null, null, OffsetDateTime.now(ZoneOffset.UTC));
                return new DeliveryResult(true, List.of());
            }
            List<ProcessingResult> processed = new ArrayList<>();
            boolean[] failed = {false};
            List<ProcessingResult> results = work.process(new DeliveryRecordOperations() {
                @Override
                public ProcessingResult processRecord(FeedRecordInput input, Rejection rejection) {
                    return process(input, rejection, null);
                }

                @Override
                public ProcessingResult processRecord(FeedRecordInput input, Rejection rejection,
                        WorkflowEngine.StatefulCheck check) {
                    return process(input, rejection, Objects.requireNonNull(check, "check"));
                }

                private ProcessingResult process(FeedRecordInput input, Rejection rejection,
                        WorkflowEngine.StatefulCheck check) {
                    if (failed[0]) {
                        throw new IllegalStateException("Delivery work cannot continue after a record failure.");
                    }
                    try {
                        if (input == null || input.recordIndex() != processed.size() || processed.size() >= recordCount) {
                            throw new IllegalArgumentException("Delivery records must be processed once in index order.");
                        }
                        ProcessingResult result = processRecordInTransaction(identity, recordCount, input, rejection, check);
                        processed.add(result);
                        return result;
                    } catch (RuntimeException | Error exception) {
                        failed[0] = true;
                        throw exception;
                    }
                }
            });
            if (failed[0] || results == null || processed.size() != recordCount || !processed.equals(results)) {
                throw new IllegalStateException("Delivery work must return the results of every record in order.");
            }
            return new DeliveryResult(false, results);
        } catch (DataAccessException exception) {
            throw retryableIfConnectionFailure(exception);
        }
    }

    @Transactional(rollbackFor = Exception.class)
    public ProcessingResult processDelivery(MessageIdentity identity, int recordCount,
            DeliveryValidator validator) {
        return processDelivery(identity, recordCount, 0, validator);
    }

    @Transactional(rollbackFor = Exception.class)
    public ProcessingResult processDelivery(MessageIdentity identity, int recordCount, int recordIndex,
            DeliveryValidator validator) {
        OutcomeRepository.requireTransaction();
        if (identity == null || identity.type() != MessageIdentity.Type.DELIVERY_ID
                || validator == null) {
            throw new IllegalArgumentException("Delivery identity and validator are required.");
        }
        try {
            MessageProgressStore.RecordStatus status = progress.beginRecord(identity, recordCount, recordIndex);
            if (status == MessageProgressStore.RecordStatus.RECORD_COMPLETE) {
                return new ProcessingResult(ProcessingStatus.RECORD_COMPLETE, null, null, null, null);
            }
            if (status == MessageProgressStore.RecordStatus.MESSAGE_COMPLETE) {
                appendOutcome(identity.value(), null, null, null, "DUPLICATE_DELIVERY_IGNORED", null,
                        null, null, null, null, null, OffsetDateTime.now(ZoneOffset.UTC));
                return new ProcessingResult(ProcessingStatus.DUPLICATE_DELIVERY,
                        "DUPLICATE_DELIVERY_IGNORED", null, null, null);
            }

            ValidatedDelivery validated = validator.validate();
            if (validated == null) {
                throw new IllegalStateException("Feed validation returned no delivery decision.");
            }
            return processRecord(identity, recordCount, validated.input(), validated.rejection());
        } catch (DataAccessException exception) {
            throw retryableIfConnectionFailure(exception);
        }
    }

    @Transactional(rollbackFor = Exception.class)
    public ProcessingResult processRecord(MessageIdentity identity, int recordCount, FeedRecordInput input,
            Rejection rejection) {
        OutcomeRepository.requireTransaction();
        try {
            return processRecordInTransaction(identity, recordCount, input, rejection);
        } catch (DataAccessException exception) {
            throw retryableIfConnectionFailure(exception);
        }
    }

    @Transactional(rollbackFor = Exception.class)
    public ProcessingResult processEnvelopeFailure(EnvelopeFailure failure) {
        OutcomeRepository.requireTransaction();
        try {
            return processEnvelopeInTransaction(failure, FailureClass.VALIDATION, "REJECT_ENVELOPE");
        } catch (DataAccessException exception) {
            throw retryableIfConnectionFailure(exception);
        }
    }

    @Transactional(rollbackFor = Exception.class)
    public ProcessingResult processTransientEnvelopeFailure(EnvelopeFailure failure) {
        OutcomeRepository.requireTransaction();
        if (failure == null || !"TRANSIENT_RETRIES_EXHAUSTED".equals(failure.reasonCode())) {
            throw new IllegalArgumentException("Transient envelope recovery requires exhausted retries.");
        }
        try {
            return processEnvelopeInTransaction(failure, FailureClass.TRANSIENT, "REJECT_TRANSIENT");
        } catch (DataAccessException exception) {
            throw retryableIfConnectionFailure(exception);
        }
    }

    private ProcessingResult processRecordInTransaction(MessageIdentity identity, int recordCount,
            FeedRecordInput input, Rejection rejection) {
        return processRecordInTransaction(identity, recordCount, input, rejection, null);
    }

    private ProcessingResult processRecordInTransaction(MessageIdentity identity, int recordCount,
            FeedRecordInput input, Rejection rejection, WorkflowEngine.StatefulCheck check) {
        if (input == null || identity == null || identity.type() != MessageIdentity.Type.DELIVERY_ID) {
            throw new IllegalArgumentException("Record processing requires an input and delivery-ID identity.");
        }
        String messageId = required(text(input.header(), "messageId", 100), "messageId", 100);
        if (!identity.value().equals(messageId)) {
            throw new IllegalArgumentException("Delivery identity must match the record header messageId.");
        }
        JsonNode declaredCount = input.header().path("recordCount");
        if (!declaredCount.isIntegralNumber() || !declaredCount.canConvertToInt()
                || declaredCount.intValue() != recordCount) {
            throw new IllegalArgumentException("Record count must match the validated envelope header.");
        }
        if (input.accepted() == (rejection != null)) {
            throw new IllegalArgumentException("A rejected record requires a rejection; accepted records must not have one.");
        }
        MessageProgressStore.RecordStatus status = progress.beginRecord(identity, recordCount, input.recordIndex());
        String source = text(input.header(), "sourceSystem", 32);
        String workflowCode = text(input.header(), "workflowCode", 64);
        String eventKey = text(input.record().path("common"), "eventKey", 64);
        OffsetDateTime now = OffsetDateTime.now(ZoneOffset.UTC);
        if (status == MessageProgressStore.RecordStatus.RECORD_COMPLETE) {
            return new ProcessingResult(ProcessingStatus.RECORD_COMPLETE, null, null, null, null);
        }
        if (status == MessageProgressStore.RecordStatus.MESSAGE_COMPLETE) {
            appendOutcome(messageId, null, null, null, "DUPLICATE_DELIVERY_IGNORED", null,
                    source, workflowCode, input.topic(), input.partition(), input.offset(), now);
            return new ProcessingResult(ProcessingStatus.DUPLICATE_DELIVERY, "DUPLICATE_DELIVERY_IGNORED", null, null, null);
        }

        String outcome;
        String reason;
        Long factKey;
        FailureClass failureClass = null;
        if (rejection != null) {
            outcome = rejection.outcome();
            reason = rejection.reasonCode();
            failureClass = rejection.failureClass();
            factKey = writer.write(rejectedInput(input, reason));
        } else {
            WorkflowEngine.Result result = check == null ? workflow.apply(input) : workflow.apply(input, check);
            outcome = result.outcome().name();
            reason = result.reasonCode();
            factKey = result.factKey();
            if (result.outcome() == WorkflowEngine.Outcome.REJECT_BUSINESS_RULE) {
                failureClass = FailureClass.BUSINESS_RULE;
                factKey = writer.write(rejectedInput(input, reason));
            } else if (result.outcome() == WorkflowEngine.Outcome.REFERENTIAL_WAIT) {
                failureClass = FailureClass.REFERENTIAL;
                factKey = writer.write(rejectedInput(input, reason));
            }
        }
        appendOutcome(messageId, input.recordIndex(), eventKey, factKey, outcome, reason,
                source, workflowCode, input.topic(), input.partition(), input.offset(), now);
        String caseId = null;
        if (failureClass != null) {
            caseId = UUID.randomUUID().toString();
            cases.open(new NewCase(caseId, factKey, messageId, input.recordIndex(), eventKey, failureClass,
                    reason, source, workflowCode, input.rawFilePath(), input.topic(), input.partition(), input.offset(), now));
        }
        progress.finishRecord(identity, recordCount, input.recordIndex());
        return new ProcessingResult(ProcessingStatus.APPLIED, outcome, reason, factKey, caseId);
    }

    private ProcessingResult processEnvelopeInTransaction(
            EnvelopeFailure failure, FailureClass failureClass, String outcome) {
        if (failure == null || failure.identity() == null) {
            throw new IllegalArgumentException("Envelope failure and delivery identity are required.");
        }
        String messageId = required(failure.messageId(), "messageId", 100);
        required(failure.reasonCode(), "reasonCode", 255);
        required(failure.rawFilePath(), "rawFilePath", 1000);
        if (failure.identity().type() == MessageIdentity.Type.RAW_SHA256) {
            if (!"UNPARSEABLE".equals(messageId)) {
                throw new IllegalArgumentException("Unparseable envelopes must use the UNPARSEABLE export ID.");
            }
        } else if (!failure.identity().value().equals(messageId)) {
            throw new IllegalArgumentException("Envelope delivery identity must match messageId.");
        }
        MessageProgressStore.RecordStatus status = progress.beginRecord(failure.identity(), 1, 0);
        OffsetDateTime now = OffsetDateTime.now(ZoneOffset.UTC);
        if (status == MessageProgressStore.RecordStatus.RECORD_COMPLETE) {
            return new ProcessingResult(ProcessingStatus.RECORD_COMPLETE, null, null, null, null);
        }
        if (status == MessageProgressStore.RecordStatus.MESSAGE_COMPLETE) {
            appendOutcome(messageId, null, null, null, "DUPLICATE_DELIVERY_IGNORED", null,
                    failure.sourceSystem(), failure.workflowCode(), failure.topic(), failure.partition(), failure.offset(), now);
            return new ProcessingResult(ProcessingStatus.DUPLICATE_DELIVERY, "DUPLICATE_DELIVERY_IGNORED", null, null, null);
        }
        appendOutcome(messageId, null, null, null, outcome, failure.reasonCode(),
                failure.sourceSystem(), failure.workflowCode(), failure.topic(), failure.partition(), failure.offset(), now);
        String caseId = null;
        if (failureClass == FailureClass.TRANSIENT) {
            caseId = UUID.randomUUID().toString();
            cases.open(new NewCase(caseId, null, messageId, null, null, failureClass, failure.reasonCode(),
                bounded(failure.sourceSystem(), 32), bounded(failure.workflowCode(), 64), failure.rawFilePath(),
                failure.topic(), failure.partition(), failure.offset(), now));
        }
        progress.finishRecord(failure.identity(), 1, 0);
        return new ProcessingResult(ProcessingStatus.APPLIED, outcome, failure.reasonCode(), null, caseId);
    }

    private void appendOutcome(String messageId, Integer recordIndex, String eventKey, Long factKey, String outcome,
            String reason, String source, String workflowCode, String topic, Integer partition, Long offset,
            OffsetDateTime createdAt) {
        outcomes.append(new OutcomeEntry(messageId, recordIndex, eventKey, factKey, outcome, reason,
                bounded(source, 32), bounded(workflowCode, 64), bounded(topic, 249), partition, offset, createdAt));
    }

    private FeedRecordInput rejectedInput(FeedRecordInput input, String reason) {
        return new FeedRecordInput(input.header(), input.record(), input.recordIndex(), input.versionNumber(),
                false, false, reason, input.receivedAt(), input.topic(), input.partition(), input.offset(),
                input.rawFilePath(), input.rawBytes());
    }

    private RuntimeException retryableIfConnectionFailure(DataAccessException exception) {
        if (DatabaseFailures.isConnectionFailure(exception)) {
            return new RecordPersistenceUnavailableException("Database connection failed; retry the record transaction.", exception);
        }
        return exception;
    }

    private static String text(JsonNode node, String field, int maximum) {
        JsonNode value = node.path(field);
        return value.isTextual() ? bounded(value.textValue(), maximum) : null;
    }

    private static String bounded(String value, int maximum) {
        return value != null && value.codePointCount(0, value.length()) <= maximum
                && value.getBytes(StandardCharsets.UTF_8).length <= maximum ? value : null;
    }

    private static String required(String value, String field, int maximum) {
        if (value == null || value.isBlank() || bounded(value, maximum) == null) {
            throw new IllegalArgumentException(field + " is required and must fit its database column.");
        }
        return value;
    }

    @FunctionalInterface
    public interface DeliveryValidator {
        ValidatedDelivery validate();
    }

    @FunctionalInterface
    public interface DeliveryWork {
        List<ProcessingResult> process(DeliveryRecordOperations operations);
    }

    @FunctionalInterface
    public interface DeliveryRecordOperations {
        ProcessingResult processRecord(FeedRecordInput input, Rejection rejection);

        default ProcessingResult processRecord(FeedRecordInput input, Rejection rejection,
                WorkflowEngine.StatefulCheck check) {
            throw new UnsupportedOperationException("Stateful validation is not supported by this record operation.");
        }
    }

    public record DeliveryResult(boolean duplicate, List<ProcessingResult> results) {
        public DeliveryResult {
            results = List.copyOf(results);
        }
    }

    public record ValidatedDelivery(FeedRecordInput input, Rejection rejection) {
        public ValidatedDelivery {
            if (input == null) {
                throw new IllegalArgumentException("Validated delivery input is required.");
            }
            if (input.accepted() == (rejection != null)) {
                throw new IllegalArgumentException("A rejected record requires a rejection; accepted records must not have one.");
            }
        }
    }

    public enum ProcessingStatus {
        APPLIED, RECORD_COMPLETE, DUPLICATE_DELIVERY
    }

    public record ProcessingResult(ProcessingStatus status, String outcome, String reasonCode, Long factKey, String caseId) {
    }

    public record Rejection(FailureClass failureClass, String reasonCode, String outcome) {
        public Rejection {
            if (failureClass == null) {
                throw new IllegalArgumentException("Failure class is required.");
            }
            required(reasonCode, "reasonCode", 255);
            required(outcome, "outcome", 40);
            String expected = switch (failureClass) {
                case VALIDATION -> "REJECT_VALIDATION";
                case BUSINESS_RULE -> "REJECT_BUSINESS_RULE";
                case REFERENTIAL -> "REFERENTIAL_WAIT";
                case TRANSIENT -> outcome;
            };
            if (!expected.equals(outcome)) {
                throw new IllegalArgumentException("Outcome does not match the failure class.");
            }
            if (failureClass == FailureClass.TRANSIENT && !"TRANSIENT_RETRIES_EXHAUSTED".equals(reasonCode)) {
                throw new IllegalArgumentException("Transient cases may open only after retries are exhausted.");
            }
        }
    }

    public record EnvelopeFailure(MessageIdentity identity, String messageId, String reasonCode, String rawFilePath,
            String sourceSystem, String workflowCode, String topic, Integer partition, Long offset) {
    }

    public static class RecordPersistenceUnavailableException extends TransientDataAccessResourceException {
        public RecordPersistenceUnavailableException(String message, Throwable cause) {
            super(message, cause);
        }
    }
}