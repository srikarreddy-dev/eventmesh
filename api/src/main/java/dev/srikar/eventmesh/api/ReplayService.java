package dev.srikar.eventmesh.api;

import dev.srikar.eventmesh.EventRecord;
import dev.srikar.eventmesh.EventStatus;
import dev.srikar.eventmesh.PostgresEventStore;
import dev.srikar.eventmesh.PublishResult;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.UUID;
import javax.sql.DataSource;
import org.springframework.stereotype.Service;

@Service
public final class ReplayService {
    private final DataSource source;
    private final PostgresEventStore events;
    private final EventMeshMetrics metrics;
    private final EventMeshMetrics metrics;
    public ReplayService(DataSource source, PostgresEventStore events, EventMeshMetrics metrics) {
        this.source = source; this.events = events; this.metrics = metrics;
    }

    /** Re-publishes the original payload as a new event identity with an auditable request key. */
    public ReplayResult replay(String tenant, UUID sourceEventId, String idempotencyKey) {
        return metrics.observe("eventmesh.event.replay", "operation", "replay",
                () -> replayInternal(tenant, sourceEventId, idempotencyKey));
    }

    private ReplayResult replayInternal(String tenant, UUID sourceEventId, String idempotencyKey) {
        if (idempotencyKey == null || idempotencyKey.isBlank() || idempotencyKey.length() > 128)
            throw new IllegalArgumentException("Idempotency-Key must be 1..128 characters");
        try (Connection connection = source.getConnection()) {
            connection.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            connection.setAutoCommit(false);
            try {
                EventRecord original = events.findByTenantAndId(connection, tenant, sourceEventId)
                        .orElseThrow(ReplayNotFoundException::new);
                UUID requestId = UUID.randomUUID();
                boolean inserted;
                try (var statement = connection.prepareStatement("""
                        INSERT INTO eventmesh_replay_requests
                            (id, tenant_id, source_event_id, idempotency_key, created_at)
                        VALUES (?, ?, ?, ?, ?)
                        ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
                        RETURNING id
                        """)) {
                    statement.setObject(1, requestId);
                    statement.setString(2, tenant);
                    statement.setObject(3, sourceEventId);
                    statement.setString(4, idempotencyKey);
                    statement.setObject(5, OffsetDateTime.now(ZoneOffset.UTC));
                    try (var rows = statement.executeQuery()) { inserted = rows.next(); }
                }
                if (!inserted) {
                    UUID existingRequest, existingSource, replayId;
                    try (var statement = connection.prepareStatement("""
                            SELECT id, source_event_id, replay_event_id
                            FROM eventmesh_replay_requests WHERE tenant_id=? AND idempotency_key=?
                            """)) {
                        statement.setString(1, tenant);
                        statement.setString(2, idempotencyKey);
                        try (var rows = statement.executeQuery()) {
                            if (!rows.next()) throw new SQLException("conflicting replay request disappeared");
                            existingRequest = rows.getObject("id", UUID.class);
                            existingSource = rows.getObject("source_event_id", UUID.class);
                            replayId = rows.getObject("replay_event_id", UUID.class);
                        }
                    }
                    if (!sourceEventId.equals(existingSource)) throw new ReplayConflictException();
                    if (replayId == null) throw new SQLException("committed replay request has no replay event");
                    EventRecord replayed = events.findByTenantAndId(connection, tenant, replayId)
                            .orElseThrow(() -> new SQLException("replay event disappeared"));
                    connection.commit();
                    metrics.replay(true);
                    return new ReplayResult(existingRequest, sourceEventId, replayed, true);
                }
                Instant now = Instant.now();
                EventRecord candidate = new EventRecord(UUID.randomUUID(), tenant,
                        "replay-" + UUID.randomUUID(), original.eventType(), original.payload(),
                        EventStatus.PENDING, 0, now, now, null);
                PublishResult published = events.publishInTransaction(connection, candidate);
                if (published.duplicate()) throw new SQLException("generated replay idempotency key collided");
                try (var statement = connection.prepareStatement("""
                        UPDATE eventmesh_replay_requests SET replay_event_id=?, completed_at=? WHERE id=?
                        """)) {
                    statement.setObject(1, published.event().id());
                    statement.setObject(2, OffsetDateTime.now(ZoneOffset.UTC));
                    statement.setObject(3, requestId);
                    if (statement.executeUpdate() != 1) throw new SQLException("replay audit row disappeared");
                }
                connection.commit();
                metrics.replay(false);
                return new ReplayResult(requestId, sourceEventId, published.event(), false);
            } catch (SQLException | RuntimeException error) {
                try { connection.rollback(); } catch (SQLException rollback) { error.addSuppressed(rollback); }
                throw error;
            }
        } catch (SQLException error) {
            throw new IllegalStateException("Event replay operation failed", error);
        }
    }
}
