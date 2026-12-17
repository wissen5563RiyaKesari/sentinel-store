package com.meridian.sentinel.store.report;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.sql.Date;
import java.time.LocalDate;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import org.springframework.core.io.ResourceLoader;
import com.meridian.sentinel.store.schema.SchemaContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class ReportRepository {
    private final JdbcTemplate jdbc;
    private final ResourceLoader resources;

    public ReportRepository(JdbcTemplate jdbc, ResourceLoader resources) {
        this.jdbc = jdbc;
        this.resources = resources;
    }

    @Transactional(readOnly = true)
    public List<Map<String, Object>> rejectedBySourceAndDay(String schema, String sourceSystem, LocalDate businessDate) {
        validateRange(businessDate, businessDate);
        return query(schema, sql("q1-rejected-by-source-day.sql"), sourceSystem, Date.valueOf(businessDate));
    }

    @Transactional(readOnly = true)
    public List<Map<String, Object>> eventVersions(String schema, String eventKey) {
        required(eventKey, "eventKey", 64);
        return query(schema, sql("q2-event-versions.sql"), eventKey);
    }

    @Transactional(readOnly = true)
    public List<Map<String, Object>> openSignificantTrades(String schema) {
        return query(schema, sql("q3-open-significant-trades.sql"));
    }

    @Transactional(readOnly = true)
    public List<Map<String, Object>> alertsForSubject(String schema, String uid) {
        required(uid, "subjectUid", 20);
        return query(schema, sql("q4-alert-subject.sql"), uid);
    }

    @Transactional(readOnly = true)
    public List<Map<String, Object>> significantBreaches(String schema) {
        return query(schema, sql("q5-significant-breach.sql"));
    }

    @Transactional(readOnly = true)
    public List<Map<String, Object>> dailySourceCounts(String schema, LocalDate startDate, LocalDate endDate) {
        validateRange(startDate, endDate);
        Date start = Date.valueOf(startDate);
        Date end = Date.valueOf(endDate);
        return query(schema, sql("q6-daily-source-counts.sql"),
                start, end, start, end, start, end, start, end);
    }

    public void validateQueryResources() {
        for (String file : List.of(
                "q1-rejected-by-source-day.sql",
                "q2-event-versions.sql",
                "q3-open-significant-trades.sql",
                "q4-alert-subject.sql",
                "q5-significant-breach.sql",
                "q6-daily-source-counts.sql")) {
            String query = sql(file);
            if (query == null || query.isBlank()) {
                throw new IllegalStateException("Empty report SQL resource: " + file);
            }
        }
    }

    private List<Map<String, Object>> query(String schema, String sql, Object... parameters) {
        List<Map<String, Object>> rows = SchemaContext.execute(jdbc, schema, (connection, selection) -> {
            try (java.sql.PreparedStatement statement = connection.prepareStatement(sql)) {
                for (int index = 0; index < parameters.length; index++) {
                    statement.setObject(index + 1, parameters[index]);
                }
                try (java.sql.ResultSet result = statement.executeQuery()) {
                    java.sql.ResultSetMetaData metadata = result.getMetaData();
                    List<Map<String, Object>> selected = new java.util.ArrayList<>();
                    while (result.next()) {
                        Map<String, Object> row = new LinkedHashMap<>();
                        for (int index = 1; index <= metadata.getColumnCount(); index++) {
                            row.put(metadata.getColumnLabel(index).toLowerCase(Locale.ROOT), result.getObject(index));
                        }
                        selected.add(row);
                    }
                    return selected;
                }
            }
        });
        List<Map<String, Object>> normalized = new java.util.ArrayList<>(rows.size());
        for (Map<String, Object> row : rows) {
            Map<String, Object> lower = new LinkedHashMap<>();
            for (Map.Entry<String, Object> entry : row.entrySet()) {
                lower.put(entry.getKey().toLowerCase(Locale.ROOT), entry.getValue());
            }
            normalized.add(lower);
        }
        return normalized;
    }

    private String sql(String file) {
        try (var stream = resources.getResource("classpath:sql/reports/" + file).getInputStream()) {
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException exception) {
            throw new UncheckedIOException("Unable to read report SQL resource " + file, exception);
        }
    }

    private void validateRange(LocalDate start, LocalDate end) {
        if (start == null || end == null) {
            throw new IllegalArgumentException("Report start and end dates are required.");
        }
        if (end.isBefore(start)) {
            throw new IllegalArgumentException("Report end date must not precede start date.");
        }
    }

    private String required(String value, String field, int maximum) {
        if (value == null || value.isBlank()
                || value.codePointCount(0, value.length()) > maximum
                || value.getBytes(StandardCharsets.UTF_8).length > maximum) {
            throw new IllegalArgumentException(field + " is required and must fit its column.");
        }
        return value;
    }
}
