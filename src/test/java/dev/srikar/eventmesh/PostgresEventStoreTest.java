package dev.srikar.eventmesh;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

public final class PostgresEventStoreTest {
    private static final Instant NOW = Instant.parse("2026-01-01T00:00:00Z");
    private static final String TENANT = UUID.randomUUID().toString();
    private static int passed;

    private static Connection connect() throws SQLException {
        return DriverManager.getConnection(System.getenv("EVENTMESH_JDBC_URL"),
                System.getenv("EVENTMESH_DB_USER"), System.getenv("EVENTMESH_DB_PASSWORD"));
    }

    public static void main(String[] args) throws Exception {
        try (Connection connection = connect(); var statement = connection.createStatement()) {
            statement.execute(Files.readString(Path.of("db/migrations/001_events.sql")));
            statement.execute(Files.readString(Path.of("db/migrations/002_worker_leases.sql")));
            statement.execute(Files.readString(Path.of("db/migrations/004_webhooks.sql")));
            statement.execute(Files.readString(Path.of("db/migrations/005_kafka_replay.sql")));
            statement.execute("CREATE TABLE IF NOT EXISTS eventmesh_test_business "
                    + "(id uuid PRIMARY KEY, description text NOT NULL)");
        }
        var store = new PostgresEventStore(PostgresEventStoreTest::connect);
        testConcurrentPublish(store);
        testTransactionRollbackAndCommit(store);
        testPersistenceAndDelivery(store);
        System.out.println("PASS: " + passed + " PostgreSQL assertions");
    }

    private static EventRecord event(String key) {
        return new EventRecord(UUID.randomUUID(), TENANT, key, "invoice.created", "payload",
                EventStatus.PENDING, 0, NOW, NOW, null);
    }

    private static void testConcurrentPublish(PostgresEventStore store) throws Exception {
        var pool = Executors.newFixedThreadPool(8);
        try {
            var tasks = new ArrayList<Callable<PublishResult>>();
            for (int i = 0; i < 20; i++) tasks.add(() -> store.publish(event("race")));
            var results = pool.invokeAll(tasks, 30, TimeUnit.SECONDS);
            int accepted = 0;
            UUID id = null;
            for (var result : results) {
                var publish = result.get();
                if (!publish.duplicate()) accepted++;
                if (id == null) id = publish.event().id();
                check(id.equals(publish.event().id()), "same canonical event");
            }
            check(accepted == 1, "one accepted publication");
            var original = store.findByIdempotencyKey(TENANT, "race").orElseThrow();
            var independent = new EventRecord(UUID.randomUUID(), TENANT + "-other", "race",
                    "invoice.created", "payload", EventStatus.PENDING, 0, NOW, NOW, null);
            check(!store.publish(independent).duplicate(), "tenant isolation");
            check(!original.id().equals(independent.id()), "distinct tenants have distinct events");
        } finally {
            pool.shutdownNow();
        }
    }

    private static void testTransactionRollbackAndCommit(PostgresEventStore store) throws Exception {
        EventRecord rolledBack = event("rollback");
        try (Connection connection = connect()) {
            connection.setAutoCommit(false);
            insertBusiness(connection, rolledBack.id());
            store.publishInTransaction(connection, rolledBack);
            check(store.findById(rolledBack.id()).isEmpty(), "uncommitted event is invisible");
            connection.rollback();
        }
        check(store.findById(rolledBack.id()).isEmpty(), "rollback removes event");
        check(!businessExists(rolledBack.id()), "rollback removes business mutation");

        EventRecord committed = event("commit");
        try (Connection connection = connect()) {
            connection.setAutoCommit(false);
            insertBusiness(connection, committed.id());
            store.publishInTransaction(connection, committed);
            connection.commit();
        }
        check(store.findById(committed.id()).isPresent(), "commit preserves event");
        check(businessExists(committed.id()), "commit preserves business mutation");
    }

    private static void insertBusiness(Connection connection, UUID id) throws SQLException {
        try (var statement = connection.prepareStatement(
                "INSERT INTO eventmesh_test_business VALUES (?, 'invoice')")) {
            statement.setObject(1, id);
            statement.executeUpdate();
        }
    }

    private static boolean businessExists(UUID id) throws SQLException {
        try (Connection connection = connect(); var statement = connection.prepareStatement(
                "SELECT id FROM eventmesh_test_business WHERE id=?")) {
            statement.setObject(1, id);
            try (var rows = statement.executeQuery()) { return rows.next(); }
        }
    }

    private static void testPersistenceAndDelivery(PostgresEventStore store) {
        var published = store.publish(event("delivery")).event();
        var reopened = new PostgresEventStore(PostgresEventStoreTest::connect);
        check(reopened.findById(published.id()).orElseThrow().equals(published), "reopen preserves state");
        check(reopened.findDue(NOW.minusSeconds(1), 100).isEmpty(), "future events not due");
        var engine = new PostgresWorker(reopened, "persistence-test", Duration.ofSeconds(30), 3,
                Duration.ofSeconds(2));
        engine.registerHandler("invoice.created", ignored -> DeliveryResult.success());
        engine.dispatchDue(100);
        var delivered = reopened.findById(published.id()).orElseThrow();
        check(delivered.status() == EventStatus.DELIVERED && delivered.attempts() == 1,
                "delivery transition persisted");
        boolean rejected = false;
        try { reopened.save(delivered); } catch (IllegalStateException expected) { rejected = true; }
        check(rejected, "stale transition rejected");
    }

    private static void check(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
        passed++;
    }
}
