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
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import javax.sql.DataSource;
import org.springframework.stereotype.Service;

@Service
public final class ReplayService {
    private final DataSource source;
    private final PostgresEventStore events;
    private final EventMeshMetrics metrics;
    public ReplayService(DataSource source, PostgresEventStore events, EventMeshMetrics metrics) {
        this.source = source; this.events = events; this.metrics = metrics;
    }

    public record ReplayPreview(UUID sourceEventId, String eventType,
            long webhookTargets, long kafkaTargets) { }

    /** Read-only estimate using one statement snapshot and the publication matching rules. */
    public ReplayPreview preview(String tenant, UUID sourceEventId) {
        try (Connection connection = source.getConnection();
                var statement = connection.prepareStatement("""
                        SELECT e.id, e.event_type,
                            (SELECT count(*) FROM eventmesh_webhook_subscriptions w
                             WHERE w.tenant_id=e.tenant_id AND w.enabled=true
                               AND (w.event_type=e.event_type OR w.event_type='*')) AS webhooks,
                            (SELECT count(*) FROM eventmesh_kafka_targets k
                             WHERE k.tenant_id=e.tenant_id AND k.enabled=true
                               AND (k.event_type=e.event_type OR k.event_type='*')) AS kafka
                        FROM eventmesh_events e WHERE e.tenant_id=? AND e.id=?
                        """)) {
            statement.setString(1, tenant);
            statement.setObject(2, sourceEventId);
            statement.setQueryTimeout(5);
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) throw new ReplayNotFoundException();
                return new ReplayPreview(rows.getObject("id", UUID.class),
                        rows.getString("event_type"), rows.getLong("webhooks"),
                        rows.getLong("kafka"));
            }
        } catch (SQLException error) {
            throw new IllegalStateException("Event replay preview failed", error);
        }
    }

    public record ReplayPolicy(int schemaVersion, String profileId, int revision,
            long maxWebhooks, long maxKafka, boolean requireDestination) {
        public ReplayPolicy {
            if (schemaVersion != 1 || profileId == null || !profileId.matches("[A-Za-z0-9_-]{1,64}")
                    || revision < 1 || maxWebhooks < 0 || maxKafka < 0) {
                throw new IllegalArgumentException("invalid replay policy");
            }
        }
    }
    public record ReplayReview(ReplayPolicy policy, ReplayPreview preview,
            List<String> findings, boolean passed, boolean replayAuthorized) { }

    /** Advisory review of one tenant-qualified snapshot; never publishes or reserves targets. */
    public ReplayReview reviewReplay(String tenant, UUID eventId, ReplayPolicy policy) {
        var snapshot = preview(tenant, eventId);
        var findings = new ArrayList<String>();
        if (snapshot.webhookTargets() > policy.maxWebhooks()) findings.add("webhook_limit");
        if (snapshot.kafkaTargets() > policy.maxKafka()) findings.add("kafka_limit");
        if (policy.requireDestination() && snapshot.webhookTargets() == 0
                && snapshot.kafkaTargets() == 0) findings.add("no_destination");
        return new ReplayReview(policy, snapshot, List.copyOf(findings), findings.isEmpty(), false);
    }

    public record ReplayEvidence(ReplayReview review, String sha256) {}
    public ReplayEvidence replayEvidence(String tenant, UUID eventId, ReplayPolicy policy) {
        var review = reviewReplay(tenant, eventId, policy);
        var s = review.preview();
        return new ReplayEvidence(review, evidenceDigest("eventmesh-replay-v1", tenant,
                eventId.toString(), s.eventType(), Long.toString(s.webhookTargets()),
                Long.toString(s.kafkaTargets()), policy.profileId(), Integer.toString(policy.revision()),
                Long.toString(policy.maxWebhooks()), Long.toString(policy.maxKafka()),
                Boolean.toString(policy.requireDestination()), Boolean.toString(review.passed()),
                String.join(",", review.findings())));
    }

    private static String evidenceDigest(String... fields) {
        try {
            var digest = java.security.MessageDigest.getInstance("SHA-256");
            for (String field : fields) {
                byte[] raw = field.getBytes(java.nio.charset.StandardCharsets.UTF_8);
                digest.update(java.nio.ByteBuffer.allocate(4).putInt(raw.length).array());
                digest.update(raw);
            }
            return java.util.HexFormat.of().formatHex(digest.digest());
        } catch (java.security.NoSuchAlgorithmException error) {
            throw new IllegalStateException("SHA-256 unavailable", error);
        }
    }

    public record DeliveryCount(String channel, String status, long count) { }
    public record DeliverySummary(UUID eventId, List<DeliveryCount> counts) { }

    /** Read-only status totals for destinations belonging to the event tenant. */
    public DeliverySummary deliverySummary(String tenant, UUID eventId) {
        try (Connection connection = source.getConnection();
                var statement = connection.prepareStatement("""
                        WITH selected AS (
                            SELECT id, tenant_id FROM eventmesh_events WHERE tenant_id=? AND id=?
                        ), grouped AS (
                            SELECT 'webhook' AS channel, d.status AS status, count(*) AS total
                            FROM selected e JOIN eventmesh_webhook_deliveries d ON d.event_id=e.id
                            JOIN eventmesh_webhook_subscriptions s
                              ON s.id=d.subscription_id AND s.tenant_id=e.tenant_id
                            GROUP BY d.status
                            UNION ALL
                            SELECT 'kafka' AS channel, d.status AS status, count(*) AS total
                            FROM selected e JOIN eventmesh_kafka_deliveries d ON d.event_id=e.id
                            JOIN eventmesh_kafka_targets t
                              ON t.id=d.target_id AND t.tenant_id=e.tenant_id
                            GROUP BY d.status
                        )
                        SELECT e.id, g.channel, g.status, g.total
                        FROM selected e LEFT JOIN grouped g ON true
                        ORDER BY g.channel, g.status
                        """)) {
            statement.setString(1, tenant);
            statement.setObject(2, eventId);
            statement.setQueryTimeout(5);
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) throw new ReplayNotFoundException();
                var counts = new ArrayList<DeliveryCount>();
                do {
                    String channel = rows.getString("channel");
                    if (channel != null) counts.add(new DeliveryCount(
                            channel, rows.getString("status"), rows.getLong("total")));
                } while (rows.next());
                return new DeliverySummary(eventId, List.copyOf(counts));
            }
        } catch (SQLException error) {
            throw new IllegalStateException("Delivery summary failed", error);
        }
    }

    public record ReplayHistoryEntry(UUID requestId, UUID replayEventId, Instant createdAt,
            Instant completedAt) { }
    public record ReplayHistory(UUID sourceEventId, List<ReplayHistoryEntry> entries, boolean truncated) { }

    /** Bounded tenant-qualified audit metadata; no idempotency keys or event payloads. */
    public ReplayHistory history(String tenant, UUID sourceEventId, int limit) {
        if (limit < 1 || limit > 100) throw new IllegalArgumentException("limit must be 1..100");
        try (Connection connection = source.getConnection();
                var statement = connection.prepareStatement("""
                        SELECT e.id AS source_id, r.id AS request_id, r.replay_event_id,
                               r.created_at, r.completed_at
                        FROM eventmesh_events e
                        LEFT JOIN eventmesh_replay_requests r
                          ON r.tenant_id=e.tenant_id AND r.source_event_id=e.id
                        WHERE e.tenant_id=? AND e.id=?
                        ORDER BY r.created_at DESC, r.id DESC
                        LIMIT ?
                        """)) {
            statement.setString(1, tenant);
            statement.setObject(2, sourceEventId);
            statement.setInt(3, limit + 1);
            statement.setQueryTimeout(5);
            try (var rows = statement.executeQuery()) {
                if (!rows.next()) throw new ReplayNotFoundException();
                var entries = new ArrayList<ReplayHistoryEntry>();
                do {
                    UUID requestId = rows.getObject("request_id", UUID.class);
                    if (requestId != null) {
                        var completed = rows.getObject("completed_at", OffsetDateTime.class);
                        entries.add(new ReplayHistoryEntry(requestId,
                                rows.getObject("replay_event_id", UUID.class),
                                rows.getObject("created_at", OffsetDateTime.class).toInstant(),
                                completed == null ? null : completed.toInstant()));
                    }
                } while (rows.next());
                boolean truncated = entries.size() > limit;
                return new ReplayHistory(sourceEventId,
                        List.copyOf(entries.subList(0, Math.min(limit, entries.size()))), truncated);
            }
        } catch (SQLException error) {
            throw new IllegalStateException("Replay history failed", error);
        }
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
