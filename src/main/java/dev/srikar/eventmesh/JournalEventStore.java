package dev.srikar.eventmesh;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.zip.CRC32;

/**
 * Single-process append-only event journal. Each line is a complete event snapshot;
 * recovery replays valid snapshots and ignores a torn or checksum-invalid tail.
 */
public final class JournalEventStore implements EventStore {
    private final Path journal;
    private final Map<UUID, EventRecord> events = new HashMap<>();
    private final Map<String, UUID> idempotency = new HashMap<>();

    public JournalEventStore(Path journal) throws IOException {
        this.journal = journal.toAbsolutePath();
        Path parent = this.journal.getParent();
        if (parent != null) Files.createDirectories(parent);
        if (Files.exists(this.journal)) recover();
        else Files.createFile(this.journal);
    }

    @Override
    public synchronized Optional<EventRecord> findByIdempotencyKey(String tenantId, String key) {
        UUID id = idempotency.get(compoundKey(tenantId, key));
        return id == null ? Optional.empty() : Optional.ofNullable(events.get(id));
    }

    @Override
    public synchronized Optional<EventRecord> findById(UUID id) {
        return Optional.ofNullable(events.get(id));
    }

    @Override
    public synchronized List<EventRecord> findDue(Instant now, int limit) {
        return events.values().stream()
                .filter(event -> event.status() == EventStatus.PENDING
                        || event.status() == EventStatus.RETRY_SCHEDULED)
                .filter(event -> !event.nextAttemptAt().isAfter(now))
                .sorted(Comparator.comparing(EventRecord::createdAt))
                .limit(Math.max(0, limit))
                .toList();
    }

    @Override
    public synchronized List<EventRecord> findAll() {
        return events.values().stream()
                .sorted(Comparator.comparing(EventRecord::createdAt))
                .toList();
    }

    @Override
    public synchronized void save(EventRecord event) {
        String body = encode(event);
        String line = body + "|" + checksum(body) + "\n";
        try (FileChannel channel = FileChannel.open(journal, StandardOpenOption.WRITE,
                StandardOpenOption.APPEND)) {
            var buffer = StandardCharsets.UTF_8.encode(line);
            while (buffer.hasRemaining()) channel.write(buffer);
            channel.force(true);
        } catch (IOException error) {
            throw new IllegalStateException("could not append event journal", error);
        }
        index(event);
    }

    private void recover() throws IOException {
        byte[] bytes = Files.readAllBytes(journal);
        int cursor = 0;
        int validEnd = 0;
        while (cursor < bytes.length) {
            int newline = cursor;
            while (newline < bytes.length && bytes[newline] != '\n') newline++;
            if (newline == bytes.length) break; // incomplete final record
            String line = new String(bytes, cursor, newline - cursor, StandardCharsets.UTF_8);
            if (!line.isBlank()) {
                int separator = line.lastIndexOf('|');
                if (separator < 0) break;
                String body = line.substring(0, separator);
                String expected = line.substring(separator + 1);
                if (!checksum(body).equals(expected)) break;
                try {
                    index(decode(body));
                } catch (RuntimeException malformed) {
                    break;
                }
            }
            validEnd = newline + 1;
            cursor = newline + 1;
        }
        if (validEnd < bytes.length) {
            try (FileChannel channel = FileChannel.open(journal, StandardOpenOption.WRITE)) {
                channel.truncate(validEnd);
                channel.force(true);
            }
        }
    }

    private void index(EventRecord event) {
        events.put(event.id(), event);
        idempotency.put(compoundKey(event.tenantId(), event.idempotencyKey()), event.id());
    }

    private static String encode(EventRecord event) {
        return String.join("|",
                event.id().toString(), b64(event.tenantId()), b64(event.idempotencyKey()),
                b64(event.eventType()), b64(event.payload()), event.status().name(),
                Integer.toString(event.attempts()), Long.toString(event.createdAt().toEpochMilli()),
                Long.toString(event.nextAttemptAt().toEpochMilli()), b64(event.lastError() == null ? "" : event.lastError()));
    }

    private static EventRecord decode(String body) {
        String[] fields = body.split("\\|", -1);
        if (fields.length != 10) throw new IllegalArgumentException("invalid journal record");
        return new EventRecord(UUID.fromString(fields[0]), unb64(fields[1]), unb64(fields[2]),
                unb64(fields[3]), unb64(fields[4]), EventStatus.valueOf(fields[5]),
                Integer.parseInt(fields[6]), Instant.ofEpochMilli(Long.parseLong(fields[7])),
                Instant.ofEpochMilli(Long.parseLong(fields[8])), emptyToNull(unb64(fields[9])));
    }

    private static String checksum(String value) {
        CRC32 crc = new CRC32();
        crc.update(value.getBytes(StandardCharsets.UTF_8));
        return Long.toHexString(crc.getValue());
    }

    private static String b64(String value) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    private static String unb64(String value) {
        return new String(Base64.getUrlDecoder().decode(value), StandardCharsets.UTF_8);
    }

    private static String emptyToNull(String value) {
        return value.isEmpty() ? null : value;
    }

    private static String compoundKey(String tenant, String key) {
        return tenant + "\u0000" + key;
    }
}
