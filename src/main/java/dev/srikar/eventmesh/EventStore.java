package dev.srikar.eventmesh;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface EventStore {
    Optional<EventRecord> findByIdempotencyKey(String tenantId, String idempotencyKey);
    Optional<EventRecord> findById(UUID id);
    List<EventRecord> findDue(Instant now, int limit);
    List<EventRecord> findAll();
    void save(EventRecord event);

    /** Atomically accept one event per tenant/key within this store instance. */
    default PublishResult publish(EventRecord candidate) {
        synchronized (this) {
            var existing = findByIdempotencyKey(candidate.tenantId(), candidate.idempotencyKey());
            if (existing.isPresent()) return new PublishResult(existing.get(), true);
            save(candidate);
            return new PublishResult(candidate, false);
        }
    }
}
