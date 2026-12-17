package com.meridian.sentinel.store.feed;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.sql.Date;
import java.sql.Savepoint;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Timestamp;
import java.time.LocalDate;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import com.fasterxml.jackson.databind.JsonNode;
import com.meridian.sentinel.store.archive.ArchiveWriter;
import com.meridian.sentinel.store.transaction.DatabaseFailures;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.io.Resource;
import org.springframework.core.io.ResourceLoader;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.SimpleJdbcInsert;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronizationManager;

@Repository
public class FeedRecordWriter {
    private static final Logger LOGGER = LoggerFactory.getLogger(FeedRecordWriter.class);

    private final JdbcTemplate jdbc;
    private final ResourceLoader resources;
    private final ArchiveWriter archiveWriter;

    public FeedRecordWriter(JdbcTemplate jdbc, ResourceLoader resources) {
        this(jdbc, resources, new ArchiveWriter("./archive"));
    }

    public FeedRecordWriter(JdbcTemplate jdbc, ResourceLoader resources, ArchiveWriter archiveWriter) {
        this.jdbc = jdbc;
        this.resources = resources;
        this.archiveWriter = archiveWriter;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public long write(FeedRecordInput input) {
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalStateException("A caller-owned database transaction is required for a feed record.");
        }
        JsonNode header = input.header();
        JsonNode common = input.record().path("common");
        JsonNode mandatory = input.record().path("mandatory");
        if (input.accepted()) {
            validateAcceptedFields(header, common, mandatory);
        }
        String messageId = text(header, "messageId", 100);
        String rawFilePath = input.rawFilePath();
        if (input.rawBytes() != null) {
            if (input.topic() == null || input.topic().isBlank()) {
                throw new IllegalArgumentException("Raw archive bytes require a Kafka topic.");
            }
            LocalDate businessDate = date(header, "businessDate");
            if (businessDate == null) {
                throw new IllegalArgumentException("Raw archive bytes require a businessDate.");
            }
            try {
                ArchiveWriter.ArchivedRecord archived = archiveWriter.archive(input.topic(), businessDate,
                        messageId, input.recordIndex(), new ByteArrayInputStream(input.rawBytes()));
                rawFilePath = archived.path().toString();
            } catch (IOException exception) {
                throw new IllegalStateException("Failed to archive record " + messageId + " index "
                        + input.recordIndex(), exception);
            }
        }
        String eventKey = text(common, "eventKey", 64);
        if (input.accepted() && (messageId == null || eventKey == null)) {
            throw new IllegalArgumentException("Accepted records require representable messageId and eventKey.");
        }
        if (!fits(rawFilePath, 1000)) {
            throw new IllegalArgumentException("Raw file path exceeds the FACT_FEED_RECORD column capacity.");
        }

        String model = text(header, "modelCode", 32);
        Map<String, Object> fact = new LinkedHashMap<>();
        fact.put("MESSAGE_ID", messageId);
        fact.put("RECORD_INDEX", input.recordIndex());
        fact.put("EVENT_KEY", eventKey);
        fact.put("VERSION_NO", input.versionNumber());
        fact.put("IS_LATEST", input.latest());
        fact.put("MODEL_KEY", lookup("DIM_MODEL", "MODEL_CODE", "MODEL_KEY", model));
        fact.put("WORKFLOW_KEY", lookup("DIM_WORKFLOW", "WORKFLOW_CODE", "WORKFLOW_KEY", text(header, "workflowCode", 64)));
        fact.put("SOURCE_KEY", lookup("DIM_SOURCE", "SOURCE_CODE", "SOURCE_KEY", text(header, "sourceSystem", 32)));
        fact.put("ACTION_KEY", lookup("DIM_ACTION", "ACTION_CODE", "ACTION_KEY", text(common, "action", 16)));
        fact.put("PRIORITY_KEY", lookup("DIM_PRIORITY", "PRIORITY_CODE", "PRIORITY_KEY", text(common, "priority", 16)));
        fact.put("CONTRACT_VERSION_KEY", lookup("DIM_CONTRACT_VERSION", "VERSION_CODE", "CONTRACT_VERSION_KEY", text(header, "contractVersion", 16)));
        fact.put("BUSINESS_DATE_KEY", dateKey(date(header, "businessDate")));
        fact.put("EVENT_DATE", sqlDate(date(common, "eventDate")));
        fact.put("STATUS", text(common, "status", 50));
        fact.put("COMMENTS", text(common, "comments", 1000));
        fact.put("LAST_MODIFIED", timestamp(common, "lastModified"));
        fact.put("RECEIVED_TS", Timestamp.from(input.receivedAt().toInstant()));
        fact.put("VALIDATION_FLAG", input.accepted());
        fact.put("REASON_CODE", bounded(input.reasonCode(), 255));
        fact.put("KAFKA_TOPIC", bounded(input.topic(), 249));
        fact.put("KAFKA_PARTITION", input.partition());
        fact.put("PARTITION_OFFSET", input.offset());
        fact.put("RAW_FILE_PATH", rawFilePath);

        Boolean lowerCaseIdentifiers = jdbc.execute((ConnectionCallback<Boolean>) connection ->
            connection.getMetaData().storesLowerCaseIdentifiers());
        String generatedKeyColumn = Boolean.TRUE.equals(lowerCaseIdentifiers) ? "fact_key" : "FACT_KEY";
        Number generated = new SimpleJdbcInsert(jdbc).withTableName("FACT_FEED_RECORD")
            .usingColumns(fact.keySet().toArray(String[]::new)).usingGeneratedKeyColumns(generatedKeyColumn)
                .executeAndReturnKey(fact);
        long factKey = generated.longValue();
        if ("M-SIGN".equals(model)) {
            writeSign(factKey, mandatory);
        } else if ("M-ALERT".equals(model)) {
            writeAlert(factKey, mandatory);
        } else if ("M-BREACH".equals(model)) {
            writeBreach(factKey, mandatory, input.record().path("extra"));
        }
        writeExtras(factKey, input.record().path("extra"));
        return factKey;
    }

    private void writeSign(long factKey, JsonNode mandatory) {
        String uid = text(mandatory, "ownerUid", 20);
        Map<String, Object> fields = fields(factKey);
        fields.put("CONTROL_TYPE", text(mandatory, "controlType", 20));
        fields.put("BOOK_OR_GROUP", text(mandatory, "bookOrGroup", 50));
        fields.put("BUSINESS_LINE", text(mandatory, "businessLine", 32));
        fields.put("OWNER_UID", uid);
        fields.put("OWNER_PERSON_KEY", personKey(uid));
        fields.put("OWNER_NAME", text(mandatory, "ownerName", 200));
        fields.put("REGION", text(mandatory, "region", 16));
        fields.put("NOTIONAL_EUR", number(mandatory.path("notionalEur")));
        fields.put("CURRENCY", text(mandatory, "currency", 3));
        insert("DTL_SIGN", fields);
    }

    private void writeAlert(long factKey, JsonNode mandatory) {
        String uid = text(mandatory, "reviewerUid", 20);
        Map<String, Object> fields = fields(factKey);
        fields.put("ALERT_TYPE", text(mandatory, "alertType", 20));
        fields.put("ESCALATED_TO", text(mandatory, "escalatedTo", 50));
        fields.put("REVIEWER_UID", uid);
        fields.put("REVIEWER_PERSON_KEY", personKey(uid));
        fields.put("POLICY_CODE", text(mandatory, "policyCode", 20));
        insert("DTL_ALERT", fields);
        JsonNode subjects = mandatory.path("subjectIds");
        if (subjects.isArray()) {
            for (int position = 0; position < subjects.size(); position++) {
                String subjectUid = textValue(subjects.get(position), 20);
                Map<String, Object> subject = fields(factKey);
                subject.put("POSITION_NO", position);
                subject.put("SUBJECT_UID", subjectUid);
                subject.put("SUBJECT_PERSON_KEY", personKey(subjectUid));
                insert("CHILD_ALERT_SUBJECT", subject);
            }
        }
    }

    private void writeBreach(long factKey, JsonNode mandatory, JsonNode extra) {
        String uid = text(mandatory, "strategyOwnerUid", 20);
        Map<String, Object> fields = fields(factKey);
        fields.put("DESK_FAMILY", text(mandatory, "deskFamily", 32));
        fields.put("BREACH_TYPE", text(mandatory, "breachType", 32));
        fields.put("BOOK_CODE", text(mandatory, "bookCode", 20));
        fields.put("BREACH_VALUE", number(mandatory.path("breachValue")));
        fields.put("LIMIT_VALUE", number(mandatory.path("limitValue")));
        fields.put("STRATEGY_OWNER_UID", uid);
        fields.put("STRATEGY_OWNER_PERSON_KEY", personKey(uid));
        JsonNode technical = mandatory.path("isTechnical");
        fields.put("IS_TECHNICAL", technical.isBoolean() ? technical.booleanValue() : null);
        fields.put("CURRENCY", text(mandatory, "currency", 3));
        insert("DTL_BREACH", fields);
        JsonNode limits = extra.path("context").path("limits");
        if (limits.isArray()) {
            for (int position = 0; position < limits.size(); position++) {
                JsonNode limit = limits.get(position);
                Map<String, Object> child = fields(factKey);
                child.put("POSITION_NO", position);
                child.put("LIMIT_NAME", text(limit, "limitName", 200));
                child.put("RISK_TYPE", text(limit, "riskType", 100));
                child.put("LIMIT_LEVEL", text(limit, "level", 100));
                child.put("CURRENCY", text(limit, "ccy", 3));
                insert("CHILD_BREACH_LIMIT", child);
            }
        }
    }

    private void writeExtras(long factKey, JsonNode extra) {
        List<Map<String, Object>> rows = new ArrayList<>();
        collectExtras(factKey, extra, "", rows);
        if (rows.isEmpty()) {
            return;
        }
        jdbc.execute((ConnectionCallback<Void>) connection -> {
            Savepoint savepoint;
            try {
                savepoint = connection.setSavepoint();
            } catch (SQLFeatureNotSupportedException exception) {
                LOGGER.warn("Skipping extras for fact {} because a savepoint is unavailable", factKey, exception);
                return null;
            }
            try {
                for (Map<String, Object> row : rows) {
                    insert("FACT_EXTRA_FIELD", row);
                }
            } catch (DataAccessException exception) {
                if (DatabaseFailures.isConnectionFailure(exception)) {
                    throw exception;
                }
                connection.rollback(savepoint);
                LOGGER.warn("Skipping extras for fact {} after database failure", factKey, exception);
            } finally {
                try {
                    connection.releaseSavepoint(savepoint);
                } catch (SQLFeatureNotSupportedException exception) {
                    LOGGER.debug("Database does not support releasing savepoints", exception);
                }
            }
            return null;
        });
    }

    private void collectExtras(long factKey, JsonNode node, String path, List<Map<String, Object>> rows) {
        if (node == null || node.isMissingNode() || node.isNull()) {
            return;
        }
        if (node.isObject()) {
            Iterator<Map.Entry<String, JsonNode>> fields = node.fields();
            while (fields.hasNext()) {
                Map.Entry<String, JsonNode> entry = fields.next();
                String key = entry.getKey().replace("~", "~0").replace("/", "~1");
                collectExtras(factKey, entry.getValue(), path + "/" + key, rows);
            }
            return;
        }
        if (node.isArray()) {
            for (int index = 0; index < node.size(); index++) {
                collectExtras(factKey, node.get(index), path + "/" + index, rows);
            }
            return;
        }
        if (path.isEmpty() || !fits(path, 255)) {
            return;
        }
        Map<String, Object> row = fields(factKey);
        row.put("FIELD_NAME", path);
        row.put("VALUE_STR", null);
        row.put("VALUE_NUM", null);
        row.put("VALUE_DATE", null);
        if (node.isNumber()) {
            BigDecimal value = number(node);
            if (value == null) {
                return;
            }
            row.put("VALUE_NUM", value);
        } else if (node.isTextual() || node.isBoolean()) {
            String value = node.asText();
            LocalDate parsedDate = parseDate(value);
            if (parsedDate != null) {
                row.put("VALUE_DATE", sqlDate(parsedDate));
            } else if (fits(value, 4000)) {
                row.put("VALUE_STR", value);
            } else {
                return;
            }
        } else {
            return;
        }
        rows.add(row);
    }

    private Long dateKey(LocalDate date) {
        if (date == null) {
            return null;
        }
        Long existing = lookup("DIM_DATE", "CALENDAR_DATE", "DATE_KEY", sqlDate(date));
        if (existing != null) {
            return existing;
        }
        String product = jdbc.execute((ConnectionCallback<String>) connection -> connection.getMetaData().getDatabaseProductName());
        String dialect = product == null ? "" : product.toLowerCase(Locale.ROOT);
        String file = dialect.contains("postgresql") ? "postgresql" : dialect.contains("oracle") ? "oracle" : null;
        if (file == null) {
            throw new IllegalStateException("Unsupported database for date dimension: " + product);
        }
        Resource resource = resources.getResource("classpath:sql/date/upsert-" + file + ".sql");
        try (var stream = resource.getInputStream()) {
            String sql = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
            try {
                jdbc.update(sql, sqlDate(date), date.getYear(), date.getMonthValue(), date.getDayOfMonth());
            } catch (DuplicateKeyException exception) {
                if (!"oracle".equals(file)) {
                    throw exception;
                }
            }
        } catch (IOException exception) {
            throw new IllegalStateException("Unable to read date dimension SQL for " + file, exception);
        }
        Long key = lookup("DIM_DATE", "CALENDAR_DATE", "DATE_KEY", sqlDate(date));
        if (key == null) {
            throw new IllegalStateException("Date dimension row was not available after upsert: " + date);
        }
        return key;
    }

    public boolean personExists(String uid) {
        if (uid == null || uid.isBlank()) {
            throw new IllegalArgumentException("Person UID is required.");
        }
        return personKey(uid) != null;
    }

    private Long personKey(String uid) {
        if (uid == null) {
            return null;
        }
        return jdbc.execute((ConnectionCallback<Long>) connection -> {
            boolean oracle = connection.getMetaData().getDatabaseProductName().toLowerCase(Locale.ROOT).contains("oracle");
            String uidColumn = oracle ? "\"UID\"" : "UID";
            try (var statement = connection.prepareStatement("SELECT PERSON_KEY FROM DIM_PERSON WHERE " + uidColumn + " = ?")) {
                statement.setString(1, uid);
                try (var result = statement.executeQuery()) {
                    return result.next() ? result.getLong(1) : null;
                }
            }
        });
    }

    private Long lookup(String table, String naturalColumn, String keyColumn, Object value) {
        if (value == null) {
            return null;
        }
        return jdbc.query("SELECT " + keyColumn + " FROM " + table + " WHERE " + naturalColumn + " = ?",
                result -> result.next() ? result.getLong(1) : null, value);
    }

    private void insert(String table, Map<String, Object> values) {
        new SimpleJdbcInsert(jdbc).withTableName(table).usingColumns(values.keySet().toArray(String[]::new)).execute(values);
    }

    private Map<String, Object> fields(long factKey) {
        Map<String, Object> values = new LinkedHashMap<>();
        values.put("FACT_KEY", factKey);
        return values;
    }

    private void validateAcceptedFields(JsonNode header, JsonNode common, JsonNode mandatory) {
        validateText(header, "messageId", 100);
        validateText(header, "modelCode", 32);
        validateText(header, "workflowCode", 64);
        validateText(header, "sourceSystem", 32);
        validateText(header, "contractVersion", 16);
        validateText(common, "eventKey", 64);
        validateText(common, "action", 16);
        validateText(common, "priority", 16);
        validateText(common, "status", 50);
        validateText(common, "comments", 1000);
        validateText(mandatory, "controlType", 20);
        validateText(mandatory, "bookOrGroup", 50);
        validateText(mandatory, "businessLine", 32);
        validateText(mandatory, "ownerUid", 20);
        validateText(mandatory, "ownerName", 200);
        validateText(mandatory, "region", 16);
        validateText(mandatory, "currency", 3);
        validateText(mandatory, "alertType", 20);
        validateText(mandatory, "escalatedTo", 50);
        validateText(mandatory, "reviewerUid", 20);
        validateText(mandatory, "policyCode", 20);
        validateText(mandatory, "deskFamily", 32);
        validateText(mandatory, "breachType", 32);
        validateText(mandatory, "bookCode", 20);
        validateText(mandatory, "strategyOwnerUid", 20);
        validateNumber(mandatory, "notionalEur");
        validateNumber(mandatory, "breachValue");
        validateNumber(mandatory, "limitValue");
        if (header.hasNonNull("businessDate") && date(header, "businessDate") == null) {
            throw new IllegalArgumentException("Accepted businessDate is not a representable date.");
        }
        if (common.hasNonNull("eventDate") && date(common, "eventDate") == null) {
            throw new IllegalArgumentException("Accepted eventDate is not a representable date.");
        }
        if (common.hasNonNull("lastModified") && timestamp(common, "lastModified") == null) {
            throw new IllegalArgumentException("Accepted lastModified is not a timestamp with an offset.");
        }
        if (mandatory.hasNonNull("isTechnical") && !mandatory.path("isTechnical").isBoolean()) {
            throw new IllegalArgumentException("Accepted isTechnical is not a boolean.");
        }
        JsonNode subjects = mandatory.path("subjectIds");
        if (subjects.isArray()) {
            for (JsonNode subject : subjects) {
                if (textValue(subject, 20) == null) {
                    throw new IllegalArgumentException("Accepted subject UID is not representable.");
                }
            }
        }
    }

    private void validateText(JsonNode node, String field, int maximum) {
        if (node.hasNonNull(field) && text(node, field, maximum) == null) {
            throw new IllegalArgumentException("Accepted " + field + " is not representable in its database column.");
        }
    }

    private void validateNumber(JsonNode node, String field) {
        if (node.hasNonNull(field) && number(node.path(field)) == null) {
            throw new IllegalArgumentException("Accepted " + field + " is not representable as DECIMAL(38,10).");
        }
    }

    private String text(JsonNode node, String field, int maximum) {
        return textValue(node.path(field), maximum);
    }

    private String textValue(JsonNode value, int maximum) {
        return value != null && value.isTextual() ? bounded(value.textValue(), maximum) : null;
    }

    private String bounded(String value, int maximum) {
        return value != null && fits(value, maximum) ? value : null;
    }

    private boolean fits(String value, int maximum) {
        return value.codePointCount(0, value.length()) <= maximum
                && value.getBytes(StandardCharsets.UTF_8).length <= maximum;
    }

    private BigDecimal number(JsonNode node) {
        if (!node.isNumber()) {
            return null;
        }
        try {
            BigDecimal value = node.decimalValue().setScale(10, RoundingMode.UNNECESSARY);
            return value.precision() <= 38 ? value : null;
        } catch (ArithmeticException exception) {
            return null;
        }
    }

    private LocalDate date(JsonNode node, String field) {
        JsonNode value = node.path(field);
        return value.isTextual() ? parseDate(value.textValue()) : null;
    }

    private LocalDate parseDate(String value) {
        try {
            return LocalDate.parse(value);
        } catch (DateTimeParseException exception) {
            return null;
        }
    }

    private Date sqlDate(LocalDate value) {
        return value == null ? null : Date.valueOf(value);
    }

    private Timestamp timestamp(JsonNode node, String field) {
        JsonNode value = node.path(field);
        if (!value.isTextual()) {
            return null;
        }
        try {
            return Timestamp.from(OffsetDateTime.parse(value.textValue()).toInstant());
        } catch (DateTimeParseException exception) {
            return null;
        }
    }
}