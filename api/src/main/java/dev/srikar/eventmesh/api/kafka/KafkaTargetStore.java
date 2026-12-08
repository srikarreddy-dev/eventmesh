package dev.srikar.eventmesh.api.kafka;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import javax.sql.DataSource;
import org.springframework.stereotype.Component;

@Component
public final class KafkaTargetStore {
    private final DataSource source;
    public KafkaTargetStore(DataSource source) { this.source = source; }

    public Optional<KafkaTarget> create(String tenant, String topic, String eventType) {
        String sql = """
                INSERT INTO eventmesh_kafka_targets (id, tenant_id, topic, event_type, enabled, created_at)
                VALUES (?, ?, ?, ?, true, ?)
                ON CONFLICT (tenant_id, topic, event_type) DO NOTHING
                RETURNING id, tenant_id, topic, event_type, enabled, created_at
                """;
        try (Connection c = source.getConnection(); PreparedStatement p = c.prepareStatement(sql)) {
            p.setObject(1, UUID.randomUUID());
            p.setString(2, tenant);
            p.setString(3, topic);
            p.setString(4, eventType);
            p.setObject(5, OffsetDateTime.now(ZoneOffset.UTC));
            try (ResultSet r = p.executeQuery()) { return r.next() ? Optional.of(readTarget(r)) : Optional.empty(); }
        } catch (SQLException e) { throw failure(e); }
    }

    public List<KafkaTarget> list(String tenant) {
        try (Connection c = source.getConnection(); PreparedStatement p = c.prepareStatement("""
                SELECT id, tenant_id, topic, event_type, enabled, created_at
                FROM eventmesh_kafka_targets WHERE tenant_id=? ORDER BY created_at DESC, id DESC
                """)) {
            p.setString(1, tenant);
            try (ResultSet r = p.executeQuery()) {
                List<KafkaTarget> out = new ArrayList<>();
                while (r.next()) out.add(readTarget(r));
                return List.copyOf(out);
            }
        } catch (SQLException e) { throw failure(e); }
    }

    public boolean disable(String tenant, UUID id) {
        try (Connection c = source.getConnection(); PreparedStatement p = c.prepareStatement(
                "UPDATE eventmesh_kafka_targets SET enabled=false WHERE tenant_id=? AND id=? AND enabled=true")) {
            p.setString(1, tenant); p.setObject(2, id);
            return p.executeUpdate() == 1;
        } catch (SQLException e) { throw failure(e); }
    }

    public int countDeliveries(UUID targetId) {
        try (Connection c = source.getConnection(); PreparedStatement p = c.prepareStatement(
                "SELECT count(*) FROM eventmesh_kafka_deliveries WHERE target_id=?")) {
            p.setObject(1, targetId);
            try (ResultSet r = p.executeQuery()) { r.next(); return r.getInt(1); }
        } catch (SQLException e) { throw failure(e); }
    }

    public List<KafkaDeliveryView> recentDeliveries(String tenant, UUID targetId, int limit) {
        if (limit < 1 || limit > 100) throw new IllegalArgumentException("limit must be 1..100");
        try (Connection c = source.getConnection(); PreparedStatement p = c.prepareStatement("""
                SELECT d.id, d.event_id, d.status, d.attempts, d.next_attempt_at, d.last_error, d.created_at
                FROM eventmesh_kafka_deliveries d
                JOIN eventmesh_kafka_targets t ON t.id=d.target_id
                WHERE t.tenant_id=? AND t.id=? ORDER BY d.created_at DESC, d.id DESC LIMIT ?
                """)) {
            p.setString(1, tenant); p.setObject(2, targetId); p.setInt(3, limit);
            try (ResultSet r = p.executeQuery()) {
                List<KafkaDeliveryView> out = new ArrayList<>();
                while (r.next()) out.add(new KafkaDeliveryView(r.getObject("id", UUID.class),
                        r.getObject("event_id", UUID.class), KafkaDeliveryStatus.valueOf(r.getString("status")),
                        r.getInt("attempts"), instant(r, "next_attempt_at"), r.getString("last_error"),
                        instant(r, "created_at")));
                return List.copyOf(out);
            }
        } catch (SQLException e) { throw failure(e); }
    }

    public Optional<KafkaDeliveryClaim> claim(String owner, Duration lease) {
        if (owner == null || owner.isBlank() || owner.length() > 128 || lease.isNegative()
                || lease.compareTo(Duration.ofMillis(1)) < 0 || lease.compareTo(Duration.ofDays(1)) > 0) {
            throw new IllegalArgumentException("invalid Kafka worker lease");
        }
        UUID token = UUID.randomUUID();
        String sql = """
                WITH candidate AS (
                    SELECT d.id FROM eventmesh_kafka_deliveries d
                    JOIN eventmesh_kafka_targets t ON t.id=d.target_id
                    WHERE t.enabled=true AND d.status IN ('PENDING','RETRY_SCHEDULED')
                      AND d.next_attempt_at <= clock_timestamp()
                      AND (d.lease_expires_at IS NULL OR d.lease_expires_at <= clock_timestamp())
                    ORDER BY d.next_attempt_at, d.created_at, d.id
                    LIMIT 1 FOR UPDATE OF d SKIP LOCKED
                )
                UPDATE eventmesh_kafka_deliveries d
                SET lease_token=?, lease_owner=?, lease_expires_at=clock_timestamp() + (? * interval '1 millisecond')
                FROM candidate, eventmesh_events e, eventmesh_kafka_targets t
                WHERE d.id=candidate.id AND e.id=d.event_id AND t.id=d.target_id
                RETURNING d.id AS delivery_id, d.event_id, d.target_id, d.attempts, d.lease_expires_at,
                    t.topic, e.tenant_id, e.event_type, e.payload, e.created_at AS event_created_at
                """;
        try (Connection c = source.getConnection(); PreparedStatement p = c.prepareStatement(sql)) {
            p.setObject(1, token); p.setString(2, owner); p.setLong(3, lease.toMillis());
            try (ResultSet r = p.executeQuery()) {
                if (!r.next()) return Optional.empty();
                return Optional.of(new KafkaDeliveryClaim(r.getObject("delivery_id", UUID.class),
                        r.getObject("event_id", UUID.class), r.getObject("target_id", UUID.class),
                        r.getString("tenant_id"), r.getString("event_type"), r.getString("payload"),
                        instant(r, "event_created_at"), r.getString("topic"), r.getInt("attempts"),
                        token, owner, instant(r, "lease_expires_at")));
            }
        } catch (SQLException e) { throw failure(e); }
    }

    public boolean complete(KafkaDeliveryClaim claim, KafkaDeliveryStatus status,
                            Duration retryDelay, String error) {
        if (status == KafkaDeliveryStatus.PENDING || retryDelay.isNegative()
                || retryDelay.compareTo(Duration.ofDays(1)) > 0
                || (status != KafkaDeliveryStatus.RETRY_SCHEDULED && !retryDelay.isZero())) {
            throw new IllegalArgumentException("invalid Kafka delivery outcome");
        }
        try (Connection c = source.getConnection(); PreparedStatement p = c.prepareStatement("""
                UPDATE eventmesh_kafka_deliveries
                SET status=?, attempts=attempts+1, next_attempt_at=clock_timestamp() + (? * interval '1 millisecond'),
                    last_error=?, lease_token=NULL, lease_owner=NULL, lease_expires_at=NULL
                WHERE id=? AND lease_token=? AND lease_owner=? AND lease_expires_at > clock_timestamp()
                  AND status IN ('PENDING','RETRY_SCHEDULED') AND attempts=?
                """)) {
            p.setString(1, status.name()); p.setLong(2, retryDelay.toMillis());
            p.setString(3, error == null ? null : error.substring(0, Math.min(1000, error.length())));
            p.setObject(4, claim.id()); p.setObject(5, claim.leaseToken());
            p.setString(6, claim.leaseOwner()); p.setInt(7, claim.attempts());
            return p.executeUpdate() == 1;
        } catch (SQLException e) { throw failure(e); }
    }

    private static KafkaTarget readTarget(ResultSet r) throws SQLException {
        return new KafkaTarget(r.getObject("id", UUID.class), r.getString("tenant_id"),
                r.getString("topic"), r.getString("event_type"), r.getBoolean("enabled"),
                instant(r, "created_at"));
    }
    private static Instant instant(ResultSet r, String column) throws SQLException {
        return r.getObject(column, OffsetDateTime.class).toInstant();
    }
    private static IllegalStateException failure(SQLException e) {
        return new IllegalStateException("Kafka target persistence operation failed", e);
    }
}
