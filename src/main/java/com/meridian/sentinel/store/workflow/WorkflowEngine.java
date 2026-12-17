package com.meridian.sentinel.store.workflow;

import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Predicate;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.meridian.sentinel.store.feed.FeedRecordInput;
import com.meridian.sentinel.store.feed.FeedRecordWriter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class WorkflowEngine {
    private static final String PROTECTED_REASON = "PROTECTED_FIELD_IGNORED:isTechnical";
    private final JdbcTemplate jdbc;
    private final FeedRecordWriter writer;

    public WorkflowEngine(JdbcTemplate jdbc, FeedRecordWriter writer) {
        this.jdbc = jdbc;
        this.writer = writer;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public Result apply(FeedRecordInput input) {
        return apply(input, (event, people) -> Optional.empty());
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public Result apply(FeedRecordInput input, StatefulCheck check) {
        UniqueInsert.requireTransaction();
        Objects.requireNonNull(check, "check");
        if (!input.accepted()) {
            throw new IllegalArgumentException("Workflow only accepts records that passed upstream validation.");
        }
        JsonNode header = input.header();
        JsonNode common = input.record().path("common");
        JsonNode mandatory = input.record().path("mandatory");
        String eventKey = required(common, "eventKey", 64);
        String action = required(common, "action", 16);
        String status = required(common, "status", 50);
        String model = required(header, "modelCode", 32);
        String workflow = required(header, "workflowCode", 64);
        OffsetDateTime modified = timestamp(common);
        if (!"CREATE".equals(action) && !"UPDATE".equals(action) && !"CLOSE".equals(action)) {
            throw new IllegalArgumentException("Unsupported workflow action: " + action);
        }
        Boolean incomingTechnical = technical(workflow, mandatory);
        String owner = owner(model, mandatory);
        Event current = lock(eventKey);

        if ("CREATE".equals(action)) {
            if (current != null) {
                return new Result(Outcome.CREATE_EXISTING_IGNORED, null, null, null);
            }
            boolean inserted = UniqueInsert.attempt(jdbc, () -> jdbc.update(
                    "INSERT INTO CONTROL_EVENT (EVENT_KEY, MODEL_CODE, WORKFLOW_CODE, STATUS, OWNER_UID, "
                            + "VERSION_NO, LAST_MODIFIED, IS_CLOSED, IS_TECHNICAL) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    eventKey, model, workflow, status, owner, 1, Timestamp.from(modified.toInstant()), false,
                    incomingTechnical));
            if (!inserted) {
                return new Result(Outcome.CREATE_EXISTING_IGNORED, null, null, null);
            }
            Optional<String> rejection = check(check, Optional.empty());
            if (rejection.isPresent()) {
                requireOne(jdbc.update("DELETE FROM CONTROL_EVENT WHERE EVENT_KEY = ?", eventKey),
                        "remove rejected create reservation");
                return new Result(Outcome.REFERENTIAL_WAIT, rejection.get(), null, null);
            }
            long factKey = writer.write(copy(input, input.record(), 1, input.reasonCode()));
            int updated = jdbc.update("UPDATE CONTROL_EVENT SET LATEST_FACT_KEY = ? WHERE EVENT_KEY = ?",
                    factKey, eventKey);
            requireOne(updated, "initialize latest fact");
            return new Result(Outcome.ACCEPTED_CREATE, input.reasonCode(), 1, factKey);
        }

        if (current == null) {
            return new Result(Outcome.REJECT_BUSINESS_RULE, "NO_OPEN_EVENT", null, null);
        }
        if (!current.model().equals(model) || !current.workflow().equals(workflow)) {
            throw new IllegalArgumentException("Existing event belongs to a different model or workflow.");
        }
        if (!modified.toInstant().isAfter(current.lastModified().toInstant())) {
            return new Result(Outcome.STALE_IGNORED, null, null, null);
        }
        if (current.closed()) {
            return new Result(Outcome.REJECT_BUSINESS_RULE, "EVENT_CLOSED", null, null);
        }
        if (current.latestFactKey() == null) {
            throw new IllegalStateException("Existing event has no latest fact: " + eventKey);
        }
        Optional<String> rejection = check(check,
                Optional.of(new EventState(current.lastModified(), current.closed())));
        if (rejection.isPresent()) {
            return new Result(Outcome.REFERENTIAL_WAIT, rejection.get(), null, null);
        }

        String reason = input.reasonCode();
        JsonNode storedRecord = input.record();
        if ("MANDATE_BREACH".equals(workflow)) {
            if (current.technical() == null) {
                throw new IllegalStateException("Existing breach has no protected isTechnical value: " + eventKey);
            }
            if (!current.technical().equals(incomingTechnical)) {
                ObjectNode replacement = ((ObjectNode) input.record()).deepCopy();
                ((ObjectNode) replacement.path("mandatory")).put("isTechnical", current.technical());
                storedRecord = replacement;
                reason = PROTECTED_REASON;
            }
        }
        int nextVersion = Math.addExact(current.version(), 1);
        long factKey = writer.write(copy(input, storedRecord, nextVersion, reason));
        int demoted = jdbc.update("UPDATE FACT_FEED_RECORD SET IS_LATEST = ? WHERE FACT_KEY = ? AND IS_LATEST = ?",
                false, current.latestFactKey(), true);
        requireOne(demoted, "demote previous fact");
        boolean closed = "CLOSE".equals(action);
        int updated = jdbc.update("UPDATE CONTROL_EVENT SET STATUS = ?, OWNER_UID = ?, VERSION_NO = ?, "
                        + "LAST_MODIFIED = ?, IS_CLOSED = ?, LATEST_FACT_KEY = ? WHERE EVENT_KEY = ? AND VERSION_NO = ?",
                status, owner, nextVersion, Timestamp.from(modified.toInstant()), closed, factKey, eventKey,
                current.version());
        requireOne(updated, "update event");
        return new Result(closed ? Outcome.ACCEPTED_CLOSE : Outcome.ACCEPTED_UPDATE, reason, nextVersion, factKey);
    }

    private Optional<String> check(StatefulCheck check, Optional<EventState> event) {
        Optional<String> rejection = Objects.requireNonNull(check.validate(event, writer::personExists),
                "stateful check result");
        rejection.ifPresent(reason -> {
            if (!reason.startsWith("UNKNOWN_UID:") || reason.length() == "UNKNOWN_UID:".length()) {
                throw new IllegalArgumentException("Stateful check must return an unknown UID reason.");
            }
        });
        return rejection;
    }

    private Event lock(String eventKey) {
        return jdbc.query("SELECT MODEL_CODE, WORKFLOW_CODE, VERSION_NO, LAST_MODIFIED, IS_CLOSED, "
                        + "IS_TECHNICAL, LATEST_FACT_KEY FROM CONTROL_EVENT WHERE EVENT_KEY = ? FOR UPDATE",
                result -> {
                    if (!result.next()) {
                        return null;
                    }
                    boolean technical = result.getBoolean("IS_TECHNICAL");
                    Boolean protectedValue = result.wasNull() ? null : technical;
                    long latest = result.getLong("LATEST_FACT_KEY");
                    Long latestFact = result.wasNull() ? null : latest;
                    return new Event(result.getString("MODEL_CODE"), result.getString("WORKFLOW_CODE"),
                            result.getInt("VERSION_NO"), result.getObject("LAST_MODIFIED", OffsetDateTime.class),
                            result.getBoolean("IS_CLOSED"), protectedValue, latestFact);
                }, eventKey);
    }

    private FeedRecordInput copy(FeedRecordInput input, JsonNode record, int version, String reason) {
        return new FeedRecordInput(input.header(), record, input.recordIndex(), version, true, true, reason,
                input.receivedAt(), input.topic(), input.partition(), input.offset(), input.rawFilePath(), input.rawBytes());
    }

    private Boolean technical(String workflow, JsonNode mandatory) {
        if (!"MANDATE_BREACH".equals(workflow)) {
            return null;
        }
        if (!(mandatory instanceof ObjectNode) || !mandatory.path("isTechnical").isBoolean()) {
            throw new IllegalArgumentException("Validated breach requires a boolean isTechnical value.");
        }
        return mandatory.path("isTechnical").booleanValue();
    }

    private String owner(String model, JsonNode mandatory) {
        String field = switch (model) {
            case "M-SIGN" -> "ownerUid";
            case "M-ALERT" -> "reviewerUid";
            case "M-BREACH" -> "strategyOwnerUid";
            default -> throw new IllegalArgumentException("Unsupported workflow model: " + model);
        };
        return required(mandatory, field, 20);
    }

    private String required(JsonNode node, String field, int maximum) {
        JsonNode value = node.path(field);
        if (!value.isTextual() || value.textValue().isBlank()
                || value.textValue().codePointCount(0, value.textValue().length()) > maximum
                || value.textValue().getBytes(StandardCharsets.UTF_8).length > maximum) {
            throw new IllegalArgumentException("Validated " + field + " is missing or cannot fit its column.");
        }
        return value.textValue();
    }

    private OffsetDateTime timestamp(JsonNode common) {
        String value = required(common, "lastModified", 100);
        try {
            return OffsetDateTime.parse(value);
        } catch (DateTimeParseException exception) {
            throw new IllegalArgumentException("Validated lastModified requires an offset timestamp.", exception);
        }
    }

    private void requireOne(int count, String operation) {
        if (count != 1) {
            throw new IllegalStateException("Could not " + operation + "; expected one row, got " + count + ".");
        }
    }

    private record Event(String model, String workflow, int version, OffsetDateTime lastModified,
            boolean closed, Boolean technical, Long latestFactKey) {
    }

    public enum Outcome {
        ACCEPTED_CREATE, ACCEPTED_UPDATE, ACCEPTED_CLOSE,
        CREATE_EXISTING_IGNORED, STALE_IGNORED, REJECT_BUSINESS_RULE, REFERENTIAL_WAIT
    }

    public record Result(Outcome outcome, String reasonCode, Integer versionNumber, Long factKey) {
    }

    @FunctionalInterface
    public interface StatefulCheck {
        Optional<String> validate(Optional<EventState> event, Predicate<String> personExists);
    }

    public record EventState(OffsetDateTime lastModified, boolean closed) {
        public EventState {
            Objects.requireNonNull(lastModified, "lastModified");
        }
    }
}