package dev.srikar.eventmesh;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/** Thread-safe in-memory store for deterministic tests and local examples. */
public final class InMemoryEventStore implements EventStore {
    private final Map<UUID, EventRecord> events = new HashMap<>();
    private final Map<String, UUID> idempotency = new HashMap<>();

    @Override public synchronized Optional<EventRecord> findByIdempotencyKey(String tenant, String key) {
        UUID id = idempotency.get(tenant + "\u0000" + key);
        return id == null ? Optional.empty() : Optional.ofNullable(events.get(id));
    }
    @Override public synchronized Optional<EventRecord> findById(UUID id) {
        return Optional.ofNullable(events.get(id));
    }
    @Override public synchronized List<EventRecord> findDue(Instant now, int limit) {
        return events.values().stream()
                .filter(e -> e.status() == EventStatus.PENDING || e.status() == EventStatus.RETRY_SCHEDULED)
                .filter(e -> !e.nextAttemptAt().isAfter(now))
                .sorted(Comparator.comparing(EventRecord::createdAt))
                .limit(Math.max(0, limit)).toList();
    }
    @Override public synchronized List<EventRecord> findAll() {
        return new ArrayList<>(events.values());
    }
    @Override public synchronized void save(EventRecord event) {
        events.put(event.id(), event);
        idempotency.put(event.tenantId() + "\u0000" + event.idempotencyKey(), event.id());
    }
}
