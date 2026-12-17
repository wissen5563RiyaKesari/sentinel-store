package com.meridian.sentinel.store.workflow;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;

public record MessageIdentity(Type type, String value) {
    public MessageIdentity {
        if (type == null || value == null || value.isBlank()
                || value.codePointCount(0, value.length()) > 100
                || value.getBytes(StandardCharsets.UTF_8).length > 100) {
            throw new IllegalArgumentException("Message identity must have a type and a representable value.");
        }
        if (type == Type.RAW_SHA256 && !value.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("Raw-message identity must be a SHA-256 hex digest.");
        }
    }

    public static MessageIdentity deliveryId(String messageId) {
        return new MessageIdentity(Type.DELIVERY_ID, messageId);
    }

    public static MessageIdentity unparseable(byte[] rawBytes) {
        if (rawBytes == null) {
            throw new IllegalArgumentException("Raw message bytes are required.");
        }
        try {
            return new MessageIdentity(Type.RAW_SHA256,
                    HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(rawBytes)));
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is unavailable.", exception);
        }
    }

    public enum Type {
        DELIVERY_ID, RAW_SHA256
    }
}