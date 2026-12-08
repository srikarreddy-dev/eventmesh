package dev.srikar.eventmesh;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/** One polling worker. Multiple instances may operate on the same PostgreSQL outbox. */
public final class PostgresWorker {
    private final PostgresEventStore store;
    private final String owner;
    private final Duration leaseDuration;
    private final int maxAttempts;
    private final Duration baseBackoff;
    private final Map<String, DeliveryHandler> handlers = new ConcurrentHashMap<>();

    public PostgresWorker(PostgresEventStore store, String owner, Duration leaseDuration,
                          int maxAttempts, Duration baseBackoff) {
        this.store = Objects.requireNonNull(store);
        this.owner = Objects.requireNonNull(owner);
        this.leaseDuration = Objects.requireNonNull(leaseDuration);
        this.baseBackoff = Objects.requireNonNull(baseBackoff);
        if (owner.isBlank() || leaseDuration.compareTo(Duration.ofMillis(1)) < 0
                || leaseDuration.compareTo(Duration.ofDays(1)) > 0 || maxAttempts < 1
                || baseBackoff.compareTo(Duration.ofMillis(1)) < 0
                || baseBackoff.compareTo(Duration.ofDays(365)) > 0) {
            throw new IllegalArgumentException("invalid worker configuration");
        }
        this.maxAttempts = maxAttempts;
    }

    public void registerHandler(String type, DeliveryHandler handler) {
        if (type == null || type.isBlank()) throw new IllegalArgumentException("event type required");
        handlers.put(type, Objects.requireNonNull(handler));
    }

    /** Claims one row at a time, so queued work does not consume the lease window. */
    public synchronized WorkerSummary dispatchDue(int limit) {
        int attempted = 0, delivered = 0, rescheduled = 0, dead = 0, lost = 0;
        for (int i = 0; i < limit; i++) {
            var optional = store.claim(owner, leaseDuration);
            if (optional.isEmpty()) break;
            EventClaim claim = optional.get();
            EventRecord event = claim.event();
            // A crash before a completion does not consume a completed-attempt slot.
            // A changed retry policy may leave an old event at or above the new limit.
            DeliveryResult result;
            if (event.attempts() >= maxAttempts) {
                result = DeliveryResult.permanentFailure("retry budget exhausted");
            } else {
                attempted++;
                result = deliver(event);
            }
            EventStatus status;
            Duration delay = Duration.ZERO;
            if (result.successful()) {
                status = EventStatus.DELIVERED;
            } else if (result.retryable() && event.attempts() < maxAttempts - 1) {
                status = EventStatus.RETRY_SCHEDULED;
                delay = backoff(event.attempts());
            } else {
                status = EventStatus.DEAD_LETTER;
            }
            if (!store.complete(claim, status, delay, result.successful() ? null : result.message())) {
                lost++;
                continue;
            }
            switch (status) {
                case DELIVERED -> delivered++;
                case RETRY_SCHEDULED -> rescheduled++;
                case DEAD_LETTER -> dead++;
                default -> throw new IllegalStateException("unexpected outcome");
            }
        }
        return new WorkerSummary(attempted, delivered, rescheduled, dead, lost);
    }

    private DeliveryResult deliver(EventRecord event) {
        DeliveryHandler handler = handlers.get(event.eventType());
        if (handler == null) return DeliveryResult.permanentFailure("no handler registered for " + event.eventType());
        try {
            DeliveryResult result = handler.deliver(event);
            return result == null ? DeliveryResult.permanentFailure("handler returned no result") : result;
        } catch (Exception error) {
            if (error instanceof InterruptedException) Thread.currentThread().interrupt();
            return DeliveryResult.retryableFailure(error.getClass().getSimpleName() + ": " + error.getMessage());
        }
    }

    private Duration backoff(int completedAttempts) {
        Duration cap = Duration.ofDays(365);
        try {
            Duration value = baseBackoff.multipliedBy(1L << Math.min(30, completedAttempts));
            return value.compareTo(cap) > 0 ? cap : value;
        } catch (ArithmeticException overflow) {
            return cap;
        }
    }
}
