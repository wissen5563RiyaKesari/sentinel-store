package com.meridian.sentinel.store.feed;

import java.time.OffsetDateTime;

import com.fasterxml.jackson.databind.JsonNode;

public record FeedRecordInput(
        JsonNode header,
        JsonNode record,
        int recordIndex,
        int versionNumber,
        boolean latest,
        boolean accepted,
        String reasonCode,
        OffsetDateTime receivedAt,
        String topic,
        Integer partition,
        Long offset,
        String rawFilePath,
        byte[] rawBytes) {
    public FeedRecordInput(JsonNode header, JsonNode record, int recordIndex, int versionNumber,
            boolean latest, boolean accepted, String reasonCode, OffsetDateTime receivedAt,
            String topic, Integer partition, Long offset, String rawFilePath) {
        this(header, record, recordIndex, versionNumber, latest, accepted, reasonCode, receivedAt,
                topic, partition, offset, rawFilePath, null);
    }

    public FeedRecordInput {
        if (header == null || record == null || receivedAt == null || rawFilePath == null || rawFilePath.isBlank()) {
            throw new IllegalArgumentException("Header, record, received timestamp and raw file path are required.");
        }
        if (recordIndex < 0 || versionNumber < 0) {
            throw new IllegalArgumentException("Record index and version number must be non-negative.");
        }
    }
}