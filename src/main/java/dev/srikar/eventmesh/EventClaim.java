package dev.srikar.eventmesh;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/** An ownership token for one delivery attempt; not a guarantee of exclusive side effects. */
public record EventClaim(EventRecord event, UUID token, String owner, Instant expiresAt) {
    public EventClaim {
        Objects.requireNonNull(event);
        Objects.requireNonNull(token);
        Objects.requireNonNull(expiresAt);
        if (owner == null || owner.isBlank()) throw new IllegalArgumentException("worker owner required");
    }
}
