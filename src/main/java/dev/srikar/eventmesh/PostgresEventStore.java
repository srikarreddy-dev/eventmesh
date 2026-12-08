package dev.srikar.eventmesh;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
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
 * publishInTransaction. Dispatch remains single-worker until lease support is added.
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
                if (rows.next()) return new PublishResult(read(rows), false);
            }
        }
        EventRecord existing = findByKey(connection, candidate.tenantId(), candidate.idempotencyKey())
                .orElseThrow(() -> new SQLException("conflicting outbox event disappeared"));
        return new PublishResult(existing, true);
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
        if (event.status() == EventStatus.PENDING) {
            throw new IllegalArgumentException("delivery updates cannot return to pending");
        }
        // An optimistic attempt check rejects stale state writes, not duplicate side effects.
        String sql = "UPDATE eventmesh_events SET status=?, attempts=?, next_attempt_at=?, last_error=? "
                + "WHERE id=? AND attempts=? AND status IN ('PENDING','RETRY_SCHEDULED')";
        try (Connection connection = connections.open();
                PreparedStatement statement = connection.prepareStatement(sql)) {
            if (!connection.getAutoCommit()) {
                throw new SQLException("connection factory must return auto-commit connections");
            }
            statement.setString(1, event.status().name());
            statement.setInt(2, event.attempts());
            statement.setObject(3, utc(event.nextAttemptAt()));
            statement.setString(4, event.lastError());
            statement.setObject(5, event.id());
            statement.setInt(6, event.attempts() - 1);
            if (statement.executeUpdate() != 1) {
                throw new IllegalStateException("stale or missing event state: " + event.id());
            }
        } catch (SQLException error) {
            throw failure(error);
        }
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
