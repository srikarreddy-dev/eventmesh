package dev.srikar.eventmesh;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/** Core event ingestion and retry engine. A single engine serializes dispatch cycles. */
public final class EventMeshEngine {
    private final EventStore store;
    private final Clock clock;
    private final int maxAttempts;
    private final Duration baseBackoff;
    private final Map<String, DeliveryHandler> handlers = new HashMap<>();

    public EventMeshEngine(EventStore store, Clock clock, int maxAttempts, Duration baseBackoff) {
        if (maxAttempts < 1 || baseBackoff.isNegative() || baseBackoff.isZero()) {
            throw new IllegalArgumentException("maxAttempts and baseBackoff must be positive");
        }
        this.store = store;
        this.clock = clock;
        this.maxAttempts = maxAttempts;
        this.baseBackoff = baseBackoff;
    }

    public synchronized void registerHandler(String eventType, DeliveryHandler handler) {
        if (eventType == null || eventType.isBlank() || handler == null) {
            throw new IllegalArgumentException("event type and handler are required");
        }
        handlers.put(eventType, handler);
    }

    public synchronized PublishResult publish(String tenantId, String idempotencyKey,
                                               String eventType, String payload) {
        validate(tenantId, idempotencyKey, eventType, payload);
        var existing = store.findByIdempotencyKey(tenantId, idempotencyKey);
        if (existing.isPresent()) return new PublishResult(existing.get(), true);
        Instant now = clock.instant();
        EventRecord event = new EventRecord(UUID.randomUUID(), tenantId, idempotencyKey,
                eventType, payload, EventStatus.PENDING, 0, now, now, null);
        store.save(event);
        return new PublishResult(event, false);
    }

    public synchronized DispatchSummary dispatchDue(int limit) {
        Instant now = clock.instant();
        int attempted = 0;
        int delivered = 0;
        int rescheduled = 0;
        int deadLettered = 0;
        for (EventRecord event : store.findDue(now, limit)) {
            attempted++;
            int nextAttempt = event.attempts() + 1;
            DeliveryHandler handler = handlers.get(event.eventType());
            DeliveryResult result;
            if (handler == null) {
                result = DeliveryResult.permanentFailure("no handler registered for " + event.eventType());
            } else {
                try {
                    result = handler.deliver(event);
                    if (result == null) result = DeliveryResult.permanentFailure("handler returned no result");
                } catch (Exception error) {
                    result = DeliveryResult.retryableFailure(error.getClass().getSimpleName() + ": " + error.getMessage());
                }
            }

            EventRecord updated;
            if (result.successful()) {
                updated = event.withDelivery(EventStatus.DELIVERED, nextAttempt, now, null);
                delivered++;
            } else if (result.retryable() && nextAttempt < maxAttempts) {
                Instant retryAt = now.plus(backoffFor(nextAttempt));
                updated = event.withDelivery(EventStatus.RETRY_SCHEDULED, nextAttempt, retryAt, result.message());
                rescheduled++;
            } else {
                updated = event.withDelivery(EventStatus.DEAD_LETTER, nextAttempt, now, result.message());
                deadLettered++;
            }
            store.save(updated);
        }
        return new DispatchSummary(attempted, delivered, rescheduled, deadLettered);
    }

    private Duration backoffFor(int attempt) {
        long multiplier = 1L << Math.min(30, Math.max(0, attempt - 1));
        try {
            return baseBackoff.multipliedBy(multiplier);
        } catch (ArithmeticException overflow) {
            return Duration.ofDays(365);
        }
    }

    private static void validate(String tenant, String key, String type, String payload) {
        if (tenant == null || tenant.isBlank() || key == null || key.isBlank()
                || type == null || type.isBlank() || payload == null) {
            throw new IllegalArgumentException("tenant, idempotency key, event type, and payload are required");
        }
    }
}
