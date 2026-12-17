package com.meridian.sentinel.store.export;

import java.io.IOException;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Timestamp;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Locale;

import com.meridian.sentinel.store.schema.SchemaContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class ExportRepository {
    private final JdbcTemplate jdbc;

    public ExportRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Transactional(readOnly = true)
    public void export(String schema, ExportView view, Path destination) throws IOException {
        validateDestination(destination);
        SchemaContext.validateSchema(schema);
        List<java.util.Map<String, Object>> rows = SchemaContext.execute(jdbc, schema, (connection, selection) -> {
            try (java.sql.PreparedStatement statement = connection.prepareStatement(
                    "SELECT * FROM " + selection.qualification() + view.tableName())) {
                try (java.sql.ResultSet result = statement.executeQuery()) {
                    java.sql.ResultSetMetaData metadata = result.getMetaData();
                    java.util.List<java.util.Map<String, Object>> selected = new java.util.ArrayList<>();
                    while (result.next()) {
                        java.util.Map<String, Object> row = new java.util.LinkedHashMap<>();
                        for (int index = 1; index <= metadata.getColumnCount(); index++) {
                            row.put(metadata.getColumnLabel(index).toLowerCase(Locale.ROOT), result.getObject(index));
                        }
                        selected.add(row);
                    }
                    return selected;
                }
            }
        });

        try (Writer writer = Files.newBufferedWriter(destination, StandardCharsets.UTF_8)) {
            writeRow(writer, view.headers());
            for (java.util.Map<String, Object> row : rows) {
                String[] values = new String[view.headers().length];
                for (int index = 0; index < view.headers().length; index++) {
                    values[index] = value(row, view.headers()[index]);
                }
                writeRow(writer, values);
            }
        }
    }

    private String value(java.util.Map<String, Object> row, String header) {
        Object value = row.get(header);
        if (value == null) {
            for (java.util.Map.Entry<String, Object> entry : row.entrySet()) {
                if (entry.getKey() != null && entry.getKey().equalsIgnoreCase(header)) {
                    value = entry.getValue();
                    break;
                }
            }
        }
        if (value instanceof Timestamp timestamp) {
            return timestamp.toInstant().atOffset(ZoneOffset.UTC).toString();
        }
        if (value instanceof OffsetDateTime dateTime) {
            return dateTime.withOffsetSameInstant(ZoneOffset.UTC).toString();
        }
        return value == null ? "" : value.toString();
    }

    private void validateDestination(Path destination) throws IOException {
        if (destination == null || destination.getParent() == null) {
            throw new IllegalArgumentException("Export destination must include a parent directory.");
        }
        Files.createDirectories(destination.getParent());
    }

    private void writeRow(Writer writer, String[] values) throws IOException {
        for (int index = 0; index < values.length; index++) {
            if (index > 0) {
                writer.write(',');
            }
            writer.write(escape(values[index]));
        }
        writer.write("\r\n");
    }

    private String escape(String value) {
        String text = value == null ? "" : value;
        if (text.indexOf(',') >= 0 || text.indexOf('"') >= 0 || text.indexOf('\r') >= 0 || text.indexOf('\n') >= 0) {
            return "\"" + text.replace("\"", "\"\"") + "\"";
        }
        return text;
    }

    public enum ExportView {
        OUTCOME("V_OUTCOME_EXPORT", new String[] {"messageId", "recordIndex", "eventKey", "outcome", "reasonCode", "createdTs"}),
        STATE("V_STATE_EXPORT", new String[] {"eventKey", "workflowCode", "status", "closed", "versions", "lastModified"}),
        HOSPITAL("V_HOSPITAL_EXPORT", new String[] {"messageId", "recordIndex", "eventKey", "failureClass", "reasonCode", "caseState", "replayOutcome"});

        private final String tableName;
        private final String[] headers;

        ExportView(String tableName, String[] headers) {
            this.tableName = tableName;
            this.headers = headers;
        }

        public String tableName() {
            return tableName;
        }

        public String[] headers() {
            return headers.clone();
        }
    }
}
