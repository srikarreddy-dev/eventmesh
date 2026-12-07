package dev.srikar.eventmesh;

import java.time.Instant;
import java.util.UUID;

public record EventRecord(
        UUID id,
        String tenantId,
        String idempotencyKey,
        String eventType,
        String payload,
        EventStatus status,
        int attempts,
        Instant createdAt,
        Instant nextAttemptAt,
        String lastError
) {
    public EventRecord {
        if (id == null || tenantId == null || tenantId.isBlank()
                || idempotencyKey == null || idempotencyKey.isBlank()
                || eventType == null || eventType.isBlank() || payload == null
                || status == null || attempts < 0 || createdAt == null || nextAttemptAt == null) {
            throw new IllegalArgumentException("invalid event record");
        }
    }

    public EventRecord withDelivery(EventStatus newStatus, int newAttempts,
                                    Instant nextAttempt, String error) {
        return new EventRecord(id, tenantId, idempotencyKey, eventType, payload,
                newStatus, newAttempts, createdAt, nextAttempt, error);
    }
}
