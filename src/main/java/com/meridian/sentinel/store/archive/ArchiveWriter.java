package com.meridian.sentinel.store.archive;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.LocalDate;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

@Service
public class ArchiveWriter {
    private static final Logger LOGGER = LoggerFactory.getLogger(ArchiveWriter.class);
    private static final Pattern TOPIC_PATTERN = Pattern.compile("[A-Za-z0-9._-]{1,249}");
    private static final Pattern ID_PATTERN = Pattern.compile("[A-Za-z0-9._-]{1,100}");
    private static final Set<String> ALLOWED_TOPICS = Set.of(
            "sentinel.feed.sign", "sentinel.feed.alert", "sentinel.feed.breach",
            "sentinel.feed.retry", "sentinel.feed.dlq");

    private final Path archiveRoot;
    private final Set<String> additionalTopics;

    @Autowired
    public ArchiveWriter(@Value("${sentinel.store.archive-root:./archive}") String archiveRoot) {
        this(archiveRoot, Set.of());
    }

    public ArchiveWriter(String archiveRoot, Set<String> additionalTopics) {
        if (archiveRoot == null || archiveRoot.isBlank()) {
            throw new IllegalArgumentException("Archive root must not be blank.");
        }
        this.archiveRoot = Path.of(archiveRoot).toAbsolutePath().normalize();
        this.additionalTopics = Set.copyOf(additionalTopics);
        for (String topic : this.additionalTopics) {
            if (!TOPIC_PATTERN.matcher(topic).matches() || ".".equals(topic) || "..".equals(topic)) {
                throw new IllegalArgumentException("Invalid archive Kafka topic: " + topic);
            }
        }
    }

    public ArchivedRecord archive(String topic, LocalDate businessDate, String messageId,
            int recordIndex, InputStream sourceBytes) throws IOException {
        validateTopic(topic);
        validateMessageId(messageId);
        if (recordIndex < 0) {
            throw new IllegalArgumentException("Archive recordIndex must be non-negative.");
        }
        if (businessDate == null) {
            throw new IllegalArgumentException("Archive businessDate is required.");
        }
        if (sourceBytes == null) {
            throw new IllegalArgumentException("Archive source bytes are required.");
        }

        Path target = archiveRoot
                .resolve(topic)
                .resolve(String.format(Locale.ROOT, "%04d", businessDate.getYear()))
                .resolve(String.format(Locale.ROOT, "%02d", businessDate.getMonthValue()))
                .resolve(messageId + "_rec" + recordIndex + ".json")
                .normalize();
        ensureInsideArchiveRoot(target);

        byte[] bytes = sourceBytes.readAllBytes();
        String sourceSha256 = sha256(bytes);

        Files.createDirectories(target.getParent());
        if (Files.exists(target, LinkOption.NOFOLLOW_LINKS)) {
            if (!Files.isRegularFile(target, LinkOption.NOFOLLOW_LINKS)) {
                throw new ArchiveCollisionException("Archive target is not a regular file: " + target);
            }
            byte[] existing = Files.readAllBytes(target);
            if (!sourceSha256.equals(sha256(existing))) {
                throw new ArchiveCollisionException("Archive target already exists with different bytes: " + target);
            }
            LOGGER.info("Reused identical archive target={} sha256={}", target, sourceSha256);
            return new ArchivedRecord(target, sourceSha256);
        }

        Path temporary = Files.createTempFile(target.getParent(), ".archive-", ".tmp");
        try {
            Files.write(temporary, bytes, StandardOpenOption.TRUNCATE_EXISTING);
            try (FileChannel channel = FileChannel.open(temporary, StandardOpenOption.READ, StandardOpenOption.WRITE);
                    FileLock ignored = channel.lock()) {
                channel.force(true);
            }
            try {
                Files.move(temporary, target, StandardCopyOption.ATOMIC_MOVE);
            } catch (FileAlreadyExistsException exception) {
                if (!Files.isRegularFile(target, LinkOption.NOFOLLOW_LINKS)) {
                    throw new ArchiveCollisionException("Archive target became non-regular: " + target);
                }
                byte[] existing = Files.readAllBytes(target);
                if (!sourceSha256.equals(sha256(existing))) {
                    throw new ArchiveCollisionException("Archive target already exists with different bytes: " + target);
                }
                LOGGER.info("Reused concurrent archive target={} sha256={}", target, sourceSha256);
                return new ArchivedRecord(target, sourceSha256);
            } catch (AtomicMoveNotSupportedException exception) {
                throw new IOException("Atomic archive move is not supported for " + target, exception);
            }
        } finally {
            Files.deleteIfExists(temporary);
        }
        LOGGER.info("Archived record target={} sha256={} recordIndex={}", target, sourceSha256, recordIndex);
        return new ArchivedRecord(target, sourceSha256);
    }

    public ArchivedRecord archiveOrphan() {
        throw new UnsupportedOperationException("Orphan reuse is verified with the owning fact transaction; use archive() for a record.");
    }

    private void validateTopic(String topic) {
        if (topic == null || !TOPIC_PATTERN.matcher(topic).matches()) {
            throw new IllegalArgumentException("Invalid archive Kafka topic: " + topic);
        }
        if (!ALLOWED_TOPICS.contains(topic) && !additionalTopics.contains(topic)) {
            throw new IllegalArgumentException("Unsupported archive Kafka topic: " + topic);
        }
    }

    private void validateMessageId(String messageId) {
        if (messageId == null || !ID_PATTERN.matcher(messageId).matches()) {
            throw new IllegalArgumentException("Invalid archive messageId: " + messageId);
        }
    }

    private void ensureInsideArchiveRoot(Path target) {
        if (!target.startsWith(archiveRoot)) {
            throw new IllegalArgumentException("Archive target escapes the configured archive root: " + target);
        }
    }

    private String sha256(byte[] bytes) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(bytes);
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA-256 is unavailable", exception);
        }
    }

    public record ArchivedRecord(Path path, String sha256) {
    }

    public static class ArchiveCollisionException extends IOException {
        public ArchiveCollisionException(String message) {
            super(message);
        }
    }
}
