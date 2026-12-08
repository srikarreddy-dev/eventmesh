package dev.srikar.eventmesh.api.webhook;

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
import org.springframework.stereotype.Repository;

@Repository
public final class WebhookStore {
    private final DataSource source;

    public WebhookStore(DataSource source) { this.source = source; }

    public Optional<WebhookSubscription> create(String tenant, String endpoint, String eventType,
                                                 byte[] ciphertext) {
        String sql = """
                INSERT INTO eventmesh_webhook_subscriptions
                    (id, tenant_id, endpoint_url, event_type, secret_ciphertext, enabled, created_at)
                VALUES (?, ?, ?, ?, ?, true, ?)
                ON CONFLICT (tenant_id, endpoint_url, event_type) DO NOTHING
                RETURNING id, tenant_id, endpoint_url, event_type, enabled, created_at
                """;
        try (Connection c = source.getConnection(); PreparedStatement p = c.prepareStatement(sql)) {
            UUID id = UUID.randomUUID();
            p.setObject(1, id);
            p.setString(2, tenant);
            p.setString(3, endpoint);
            p.setString(4, eventType);
            p.setBytes(5, ciphertext);
            p.setObject(6, OffsetDateTime.now(ZoneOffset.UTC));
            try (ResultSet r = p.executeQuery()) {
                return r.next() ? Optional.of(readSubscription(r)) : Optional.empty();
            }
        } catch (SQLException e) { throw failure(e); }
    }

    public List<WebhookSubscription> list(String tenant) {
        String sql = """
                SELECT id, tenant_id, endpoint_url, event_type, enabled, created_at
                FROM eventmesh_webhook_subscriptions WHERE tenant_id=?
                ORDER BY created_at DESC, id DESC
                """;
        try (Connection c = source.getConnection(); PreparedStatement p = c.prepareStatement(sql)) {
            p.setString(1, tenant);
            try (ResultSet r = p.executeQuery()) {
                List<WebhookSubscription> out = new ArrayList<>();
                while (r.next()) out.add(readSubscription(r));
                return List.copyOf(out);
            }
        } catch (SQLException e) { throw failure(e); }
    }

    public boolean disable(String tenant, UUID id) {
        try (Connection c = source.getConnection(); PreparedStatement p = c.prepareStatement(
                "UPDATE eventmesh_webhook_subscriptions SET enabled=false WHERE tenant_id=? AND id=? AND enabled=true")) {
            p.setString(1, tenant);
            p.setObject(2, id);
            return p.executeUpdate() == 1;
        } catch (SQLException e) { throw failure(e); }
    }

    public int countDeliveries(UUID subscriptionId) {
        try (Connection c = source.getConnection(); PreparedStatement p = c.prepareStatement(
                "SELECT count(*) FROM eventmesh_webhook_deliveries WHERE subscription_id=?")) {
            p.setObject(1, subscriptionId);
            try (ResultSet r = p.executeQuery()) { r.next(); return r.getInt(1); }
        } catch (SQLException e) { throw failure(e); }
    }

    public List<WebhookDeliveryView> recentDeliveries(String tenant, UUID subscriptionId, int limit) {
        if (limit < 1 || limit > 100) throw new IllegalArgumentException("limit must be 1..100");
        String sql = """
                SELECT d.id, d.event_id, d.status, d.attempts, d.next_attempt_at,
                       d.last_status_code, d.last_error, d.created_at
                FROM eventmesh_webhook_deliveries d
                JOIN eventmesh_webhook_subscriptions s ON s.id=d.subscription_id
                WHERE s.tenant_id=? AND s.id=?
                ORDER BY d.created_at DESC, d.id DESC LIMIT ?
                """;
        try (Connection c = source.getConnection(); PreparedStatement p = c.prepareStatement(sql)) {
            p.setString(1, tenant);
            p.setObject(2, subscriptionId);
            p.setInt(3, limit);
            try (ResultSet r = p.executeQuery()) {
                List<WebhookDeliveryView> out = new ArrayList<>();
                while (r.next()) out.add(new WebhookDeliveryView(r.getObject("id", UUID.class),
                        r.getObject("event_id", UUID.class),
                        WebhookDeliveryStatus.valueOf(r.getString("status")), r.getInt("attempts"),
                        instant(r, "next_attempt_at"), (Integer) r.getObject("last_status_code"),
                        r.getString("last_error"), instant(r, "created_at")));
                return List.copyOf(out);
            }
        } catch (SQLException e) { throw failure(e); }
    }

    public Optional<WebhookDeliveryClaim> claim(String owner, Duration lease) {
        if (owner == null || owner.isBlank() || owner.length() > 128 || lease.isNegative()
                || lease.compareTo(Duration.ofMillis(1)) < 0
                || lease.compareTo(Duration.ofDays(1)) > 0) {
            throw new IllegalArgumentException("invalid worker lease");
        }
        UUID token = UUID.randomUUID();
        String sql = """
                WITH candidate AS (
                    SELECT d.id
                    FROM eventmesh_webhook_deliveries d
                    JOIN eventmesh_webhook_subscriptions s ON s.id=d.subscription_id
                    WHERE s.enabled=true
                      AND d.status IN ('PENDING','RETRY_SCHEDULED')
                      AND d.next_attempt_at <= clock_timestamp()
                      AND (d.lease_expires_at IS NULL OR d.lease_expires_at <= clock_timestamp())
                    ORDER BY d.next_attempt_at, d.created_at, d.id
                    LIMIT 1 FOR UPDATE OF d SKIP LOCKED
                )
                UPDATE eventmesh_webhook_deliveries d
                SET lease_token=?, lease_owner=?,
                    lease_expires_at=clock_timestamp() + (? * interval '1 millisecond')
                FROM candidate, eventmesh_events e, eventmesh_webhook_subscriptions s
                WHERE d.id=candidate.id AND e.id=d.event_id AND s.id=d.subscription_id
                RETURNING d.id AS delivery_id, d.event_id, d.subscription_id, d.attempts,
                    d.lease_expires_at, s.endpoint_url, s.secret_ciphertext,
                    e.tenant_id, e.event_type, e.payload, e.created_at AS event_created_at
                """;
        try (Connection c = source.getConnection(); PreparedStatement p = c.prepareStatement(sql)) {
            p.setObject(1, token);
            p.setString(2, owner);
            p.setLong(3, lease.toMillis());
            try (ResultSet r = p.executeQuery()) {
                if (!r.next()) return Optional.empty();
                return Optional.of(new WebhookDeliveryClaim(r.getObject("delivery_id", UUID.class),
                        r.getObject("event_id", UUID.class), r.getObject("subscription_id", UUID.class),
                        r.getString("tenant_id"), r.getString("event_type"), r.getString("payload"),
                        instant(r, "event_created_at"), r.getString("endpoint_url"),
                        r.getBytes("secret_ciphertext"), r.getInt("attempts"), token, owner,
                        instant(r, "lease_expires_at")));
            }
        } catch (SQLException e) { throw failure(e); }
    }

    public boolean complete(WebhookDeliveryClaim claim, WebhookDeliveryStatus status,
                            Duration retryDelay, Integer httpStatus, String error) {
        if (status == WebhookDeliveryStatus.PENDING || retryDelay.isNegative()
                || retryDelay.compareTo(Duration.ofDays(1)) > 0
                || (status != WebhookDeliveryStatus.RETRY_SCHEDULED && !retryDelay.isZero())) {
            throw new IllegalArgumentException("invalid delivery outcome");
        }
        String sql = """
                UPDATE eventmesh_webhook_deliveries
                SET status=?, attempts=attempts+1,
                    next_attempt_at=clock_timestamp() + (? * interval '1 millisecond'),
                    last_status_code=?, last_error=?,
                    lease_token=NULL, lease_owner=NULL, lease_expires_at=NULL
                WHERE id=? AND lease_token=? AND lease_owner=?
                  AND lease_expires_at > clock_timestamp()
                  AND status IN ('PENDING','RETRY_SCHEDULED') AND attempts=?
                """;
        try (Connection c = source.getConnection(); PreparedStatement p = c.prepareStatement(sql)) {
            p.setString(1, status.name());
            p.setLong(2, retryDelay.toMillis());
            if (httpStatus == null) p.setNull(3, java.sql.Types.INTEGER); else p.setInt(3, httpStatus);
            p.setString(4, error == null ? null : error.substring(0, Math.min(1000, error.length())));
            p.setObject(5, claim.id());
            p.setObject(6, claim.leaseToken());
            p.setString(7, claim.leaseOwner());
            p.setInt(8, claim.attempts());
            return p.executeUpdate() == 1;
        } catch (SQLException e) { throw failure(e); }
    }

    private static WebhookSubscription readSubscription(ResultSet r) throws SQLException {
        return new WebhookSubscription(r.getObject("id", UUID.class), r.getString("tenant_id"),
                r.getString("endpoint_url"), r.getString("event_type"), r.getBoolean("enabled"),
                instant(r, "created_at"));
    }

    private static Instant instant(ResultSet r, String name) throws SQLException {
        return r.getObject(name, OffsetDateTime.class).toInstant();
    }

    private static IllegalStateException failure(SQLException e) {
        return new IllegalStateException("Webhook persistence operation failed", e);
    }
}
