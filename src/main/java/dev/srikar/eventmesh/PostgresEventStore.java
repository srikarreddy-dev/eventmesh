package dev.srikar.eventmesh;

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
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * PostgreSQL-backed event outbox. The caller owns business transactions supplied to
 * publishInTransaction. Workers must claim rows before executing delivery handlers.
 */
public final class PostgresEventStore implements EventStore {
    @FunctionalInterface
    public interface ConnectionFactory {
        Connection open() throws SQLException;
    }

    private static final String COLUMNS =
            "id, tenant_id, idempotency_key, event_type, payload, status, attempts, "
            + "created_at, next_attempt_at, last_error";
    private final ConnectionFactory connections;

    public PostgresEventStore(ConnectionFactory connections) {
        this.connections = Objects.requireNonNull(connections);
    }

    @Override
    public PublishResult publish(EventRecord candidate) {
        try (Connection connection = connections.open()) {
            connection.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            connection.setAutoCommit(false);
            try {
                PublishResult result = publishInTransaction(connection, candidate);
                connection.commit();
                return result;
            } catch (SQLException | RuntimeException error) {
                try {
                    connection.rollback();
                } catch (SQLException rollbackError) {
                    error.addSuppressed(rollbackError);
                }
                throw error;
            }
        } catch (SQLException error) {
            throw failure(error);
        }
    }

    /**
     * Append a pending event in the same transaction as a business mutation.
     * Does not commit, roll back, or close the caller's connection.
     * READ COMMITTED is required for the conflict-followed-by-select behavior.
     */
    public PublishResult publishInTransaction(Connection connection, EventRecord candidate)
            throws SQLException {
        Objects.requireNonNull(candidate);
        if (connection.getAutoCommit()
                || connection.getTransactionIsolation() != Connection.TRANSACTION_READ_COMMITTED) {
            throw new IllegalArgumentException("an explicit READ COMMITTED transaction is required");
        }
        if (candidate.status() != EventStatus.PENDING || candidate.attempts() != 0) {
            throw new IllegalArgumentException("new outbox events must be pending with zero attempts");
        }
        String sql = "INSERT INTO eventmesh_events (" + COLUMNS
                + ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) "
                + "ON CONFLICT (tenant_id, idempotency_key) DO NOTHING RETURNING " + COLUMNS;
        EventRecord inserted = null;
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setObject(1, candidate.id());
            statement.setString(2, candidate.tenantId());
            statement.setString(3, candidate.idempotencyKey());
            statement.setString(4, candidate.eventType());
            statement.setString(5, candidate.payload());
            statement.setString(6, candidate.status().name());
            statement.setInt(7, candidate.attempts());
            statement.setObject(8, utc(candidate.createdAt()));
            statement.setObject(9, utc(candidate.nextAttemptAt()));
            statement.setString(10, candidate.lastError());
            try (ResultSet rows = statement.executeQuery()) {
                if (rows.next()) inserted = read(rows);
            }
        }
        if (inserted != null) {
            enqueueWebhookDeliveries(connection, inserted);
            enqueueKafkaDeliveries(connection, inserted);
            return new PublishResult(inserted, false);
        }
        EventRecord existing = findByKey(connection, candidate.tenantId(), candidate.idempotencyKey())
                .orElseThrow(() -> new SQLException("conflicting outbox event disappeared"));
        return new PublishResult(existing, true);
    }

    /** Fan out in the same transaction as the event publication. */
    private static void enqueueWebhookDeliveries(Connection connection, EventRecord event)
            throws SQLException {
        String sql = """
                INSERT INTO eventmesh_webhook_deliveries
                    (id, event_id, subscription_id, status, attempts, next_attempt_at, created_at)
                SELECT gen_random_uuid(), ?, id, 'PENDING', 0, ?, ?
                FROM eventmesh_webhook_subscriptions
                WHERE tenant_id=? AND enabled=true AND (event_type=? OR event_type='*')
                ON CONFLICT (event_id, subscription_id) DO NOTHING
                """;
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setObject(1, event.id());
            statement.setObject(2, utc(event.createdAt()));
            statement.setObject(3, utc(event.createdAt()));
            statement.setString(4, event.tenantId());
            statement.setString(5, event.eventType());
            statement.executeUpdate();
        }
    }

    /** Fan out matching Kafka targets in the same publication transaction. */
    private static void enqueueKafkaDeliveries(Connection connection, EventRecord event)
            throws SQLException {
        String sql = """
                INSERT INTO eventmesh_kafka_deliveries
                    (id, event_id, target_id, status, attempts, next_attempt_at, created_at)
                SELECT gen_random_uuid(), ?, id, 'PENDING', 0, ?, ?
                FROM eventmesh_kafka_targets
                WHERE tenant_id=? AND enabled=true AND (event_type=? OR event_type='*')
                ON CONFLICT (event_id, target_id) DO NOTHING
                """;
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setObject(1, event.id());
            statement.setObject(2, utc(event.createdAt()));
            statement.setObject(3, utc(event.createdAt()));
            statement.setString(4, event.tenantId());
            statement.setString(5, event.eventType());
            statement.executeUpdate();
        }
    }

    /** Tenant-qualified lookup on a caller-owned transaction. */
    public Optional<EventRecord> findByTenantAndId(Connection connection, String tenantId, UUID id)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT " + COLUMNS + " FROM eventmesh_events WHERE tenant_id=? AND id=?")) {
            statement.setString(1, tenantId);
            statement.setObject(2, id);
            return first(statement);
        }
    }

    @Override
    public Optional<EventRecord> findByIdempotencyKey(String tenantId, String key) {
        try (Connection connection = connections.open()) {
            return findByKey(connection, tenantId, key);
        } catch (SQLException error) {
            throw failure(error);
        }
    }

    private static Optional<EventRecord> findByKey(Connection connection, String tenant, String key)
            throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "SELECT " + COLUMNS + " FROM eventmesh_events WHERE tenant_id=? AND idempotency_key=?")) {
            statement.setString(1, tenant);
            statement.setString(2, key);
            return first(statement);
        }
    }

    @Override
    public Optional<EventRecord> findById(UUID id) {
        try (Connection connection = connections.open();
                PreparedStatement statement = connection.prepareStatement(
                        "SELECT " + COLUMNS + " FROM eventmesh_events WHERE id=?")) {
            statement.setObject(1, id);
            return first(statement);
        } catch (SQLException error) {
            throw failure(error);
        }
    }

    /** Tenant-qualified lookup. */
    public Optional<EventRecord> findByTenantAndId(String tenantId, UUID id) {
        try (Connection connection = connections.open();
                PreparedStatement statement = connection.prepareStatement(
                        "SELECT " + COLUMNS + " FROM eventmesh_events WHERE tenant_id=? AND id=?")) {
            statement.setString(1, tenantId);
            statement.setObject(2, id);
            return first(statement);
        } catch (SQLException error) { throw failure(error); }
    }

    /** Bounded recent events for one tenant, with optional status filtering. */
    public List<EventRecord> findRecent(String tenantId, EventStatus status, int limit) {
        if (limit < 1 || limit > 100) throw new IllegalArgumentException("limit must be 1..100");
        String sql = "SELECT " + COLUMNS + " FROM eventmesh_events WHERE tenant_id=?"
                + (status == null ? "" : " AND status=?")
                + " ORDER BY created_at DESC, id DESC LIMIT ?";
        try (Connection connection = connections.open();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, tenantId);
            if (status == null) statement.setInt(2, limit);
            else {
                statement.setString(2, status.name());
                statement.setInt(3, limit);
            }
            return all(statement);
        } catch (SQLException error) { throw failure(error); }
    }

    @Override
    public List<EventRecord> findDue(Instant now, int limit) {
        try (Connection connection = connections.open();
                PreparedStatement statement = connection.prepareStatement(
                        "SELECT " + COLUMNS + " FROM eventmesh_events "
                        + "WHERE status IN ('PENDING','RETRY_SCHEDULED') AND next_attempt_at<=? "
                        + "ORDER BY next_attempt_at, created_at, id LIMIT ?")) {
            statement.setObject(1, utc(now));
            statement.setInt(2, Math.max(0, limit));
            return all(statement);
        } catch (SQLException error) {
            throw failure(error);
        }
    }

    @Override
    public List<EventRecord> findAll() {
        try (Connection connection = connections.open();
                PreparedStatement statement = connection.prepareStatement(
                        "SELECT " + COLUMNS + " FROM eventmesh_events ORDER BY created_at, id")) {
            return all(statement);
        } catch (SQLException error) {
            throw failure(error);
        }
    }

    @Override
    public void save(EventRecord event) {
        if (event.attempts() == 0) {
            PublishResult result = publish(event);
            if (!result.event().id().equals(event.id())) {
                throw new IllegalStateException("event idempotency key is already in use");
            }
            return;
        }
        throw new IllegalStateException("PostgreSQL delivery updates require a lease; use complete");
    }

    /**
     * Claim one eligible event with a short atomic database statement. The statement
     * commits before the external handler runs. All expiry decisions use database time.
     */
    public Optional<EventClaim> claim(String owner, Duration leaseDuration) {
        if (owner == null || owner.isBlank()) throw new IllegalArgumentException("worker owner required");
        long millis = durationMillis(leaseDuration, false);
        UUID token = UUID.randomUUID();
        String sql = """
                WITH candidate AS (
                    SELECT id AS candidate_id FROM eventmesh_events
                    WHERE status IN ('PENDING','RETRY_SCHEDULED')
                      AND next_attempt_at <= statement_timestamp()
                      AND (lease_expires_at IS NULL OR lease_expires_at <= statement_timestamp())
                    ORDER BY next_attempt_at, created_at, id
                    LIMIT 1 FOR UPDATE SKIP LOCKED
                )
                UPDATE eventmesh_events e
                SET lease_token=?, lease_owner=?,
                    lease_expires_at=clock_timestamp() + (? * interval '1 millisecond')
                FROM candidate WHERE e.id=candidate.candidate_id
                RETURNING
                """ + COLUMNS + ", lease_expires_at";
        try (Connection connection = connections.open();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            requireAutoCommit(connection);
            statement.setObject(1, token);
            statement.setString(2, owner);
            statement.setLong(3, millis);
            try (ResultSet rows = statement.executeQuery()) {
                if (!rows.next()) return Optional.empty();
                return Optional.of(new EventClaim(read(rows), token, owner,
                        rows.getObject("lease_expires_at", OffsetDateTime.class).toInstant()));
            }
        } catch (SQLException error) {
            throw failure(error);
        }
    }

    /**
     * Persist an outcome only if the original token still owns an unexpired lease.
     * A false return means the handler outcome was NOT persisted and must not be retried
     * with this token. The next owner may already have delivered the event.
     */
    public boolean complete(EventClaim claim, EventStatus status, Duration retryDelay, String error) {
        Objects.requireNonNull(claim);
        Objects.requireNonNull(status);
        if (status == EventStatus.PENDING) throw new IllegalArgumentException("invalid outcome");
        long millis = durationMillis(retryDelay, true);
        if (status != EventStatus.RETRY_SCHEDULED && millis != 0) {
            throw new IllegalArgumentException("only retry outcomes may have a delay");
        }
        String sql = """
                UPDATE eventmesh_events SET status=?, attempts=attempts+1,
                    next_attempt_at=clock_timestamp() + (? * interval '1 millisecond'),
                    last_error=?, lease_token=NULL, lease_owner=NULL, lease_expires_at=NULL
                WHERE id=? AND lease_token=? AND lease_owner=?
                  AND lease_expires_at > clock_timestamp()
                  AND status IN ('PENDING','RETRY_SCHEDULED')
                  AND attempts=?
                """;
        try (Connection connection = connections.open();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            requireAutoCommit(connection);
            statement.setString(1, status.name());
            statement.setLong(2, millis);
            statement.setString(3, error);
            statement.setObject(4, claim.event().id());
            statement.setObject(5, claim.token());
            statement.setString(6, claim.owner());
            statement.setInt(7, claim.event().attempts());
            return statement.executeUpdate() == 1;
        } catch (SQLException ex) {
            throw failure(ex);
        }
    }

    private static void requireAutoCommit(Connection connection) throws SQLException {
        if (!connection.getAutoCommit()) {
            throw new SQLException("connection factory must return auto-commit connections");
        }
    }

    private static long durationMillis(Duration duration, boolean allowZero) {
        Objects.requireNonNull(duration);
        if (duration.isNegative() || duration.compareTo(Duration.ofDays(365)) > 0
                || (!allowZero && duration.compareTo(Duration.ofMillis(1)) < 0)
                || (allowZero && !duration.isZero() && duration.compareTo(Duration.ofMillis(1)) < 0)) {
            throw new IllegalArgumentException("duration must be 1ms to 365 days, or zero for completion");
        }
        return duration.toMillis();
    }

    private static Optional<EventRecord> first(PreparedStatement statement) throws SQLException {
        try (ResultSet rows = statement.executeQuery()) {
            return rows.next() ? Optional.of(read(rows)) : Optional.empty();
        }
    }

    private static List<EventRecord> all(PreparedStatement statement) throws SQLException {
        try (ResultSet rows = statement.executeQuery()) {
            List<EventRecord> events = new ArrayList<>();
            while (rows.next()) events.add(read(rows));
            return List.copyOf(events);
        }
    }

    private static EventRecord read(ResultSet rows) throws SQLException {
        return new EventRecord(rows.getObject("id", UUID.class), rows.getString("tenant_id"),
                rows.getString("idempotency_key"), rows.getString("event_type"),
                rows.getString("payload"), EventStatus.valueOf(rows.getString("status")),
                rows.getInt("attempts"), rows.getObject("created_at", OffsetDateTime.class).toInstant(),
                rows.getObject("next_attempt_at", OffsetDateTime.class).toInstant(),
                rows.getString("last_error"));
    }

    private static OffsetDateTime utc(Instant instant) {
        return instant.atOffset(ZoneOffset.UTC);
    }

    private static IllegalStateException failure(SQLException error) {
        return new IllegalStateException("PostgreSQL event store operation failed", error);
    }
}
