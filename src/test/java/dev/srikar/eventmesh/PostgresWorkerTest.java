package dev.srikar.eventmesh;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public final class PostgresWorkerTest {
    private static final String TENANT = UUID.randomUUID().toString();
    private static final Duration LEASE = Duration.ofSeconds(30);
    private static int passed;

    private static Connection connect() throws SQLException {
        return DriverManager.getConnection(System.getenv("EVENTMESH_JDBC_URL"),
                System.getenv("EVENTMESH_DB_USER"), System.getenv("EVENTMESH_DB_PASSWORD"));
    }

    public static void main(String[] args) throws Exception {
        var store = new PostgresEventStore(PostgresWorkerTest::connect);
        testConcurrentWorkers(store);
        testReclaimAndFence(store);
        testRetryAndDeadLetter(store);
        System.out.println("PASS: " + passed + " worker assertions");
    }

    private static EventRecord publish(PostgresEventStore store, String key) {
        Instant now = Instant.parse("2026-01-01T00:00:00Z");
        return store.publish(new EventRecord(UUID.randomUUID(), TENANT, key, "worker.test",
                "payload", EventStatus.PENDING, 0, now, now, null)).event();
    }

    private static void testConcurrentWorkers(PostgresEventStore store) throws Exception {
        Set<UUID> ids = new HashSet<>();
        for (int i = 0; i < 40; i++) ids.add(publish(store, "parallel-" + i).id());
        var calls = new ConcurrentHashMap<UUID, AtomicInteger>();
        var pool = Executors.newFixedThreadPool(4);
        try {
            var tasks = new ArrayList<Callable<WorkerSummary>>();
            for (int i = 0; i < 4; i++) {
                var worker = new PostgresWorker(store, "parallel-" + i, LEASE, 3, Duration.ofSeconds(1));
                worker.registerHandler("worker.test", event -> {
                    calls.computeIfAbsent(event.id(), ignored -> new AtomicInteger()).incrementAndGet();
                    return DeliveryResult.success();
                });
                tasks.add(() -> worker.dispatchDue(100));
            }
            int delivered = 0;
            for (var future : pool.invokeAll(tasks, 60, TimeUnit.SECONDS)) {
                var summary = future.get();
                delivered += summary.delivered();
                check(summary.lostLeases() == 0, "healthy workers retain ownership");
            }
            check(delivered == ids.size(), "all events delivered");
            check(calls.keySet().equals(ids), "all expected events handled");
            check(calls.values().stream().allMatch(n -> n.get() == 1), "one handler call per event in healthy run");
            for (UUID id : ids) {
                var event = store.findById(id).orElseThrow();
                check(event.status() == EventStatus.DELIVERED && event.attempts() == 1, "persisted outcome");
            }
        } finally {
            pool.shutdownNow();
        }
    }

    private static void testReclaimAndFence(PostgresEventStore store) throws Exception {
        var event = publish(store, "crash");
        var old = store.claim("crashed", LEASE).orElseThrow();
        check(old.event().id().equals(event.id()), "claim correct event");
        check(store.claim("other", LEASE).isEmpty(), "active lease excludes other workers");
        expire(event.id());
        check(!store.complete(old, EventStatus.DELIVERED, Duration.ZERO, null), "expired owner rejected before reclaim");
        var current = store.claim("replacement", LEASE).orElseThrow();
        check(current.event().id().equals(event.id()), "crashed worker event reclaimed");
        check(!old.token().equals(current.token()), "new fencing token");
        check(!store.complete(old, EventStatus.DEAD_LETTER, Duration.ZERO, "stale"), "old token rejected");
        check(store.complete(current, EventStatus.DELIVERED, Duration.ZERO, null), "replacement completes");
        check(!store.complete(current, EventStatus.DELIVERED, Duration.ZERO, null), "completion is single use");
        check(store.findById(event.id()).orElseThrow().attempts() == 1, "crash does not count as completed attempt");
    }

    private static void testRetryAndDeadLetter(PostgresEventStore store) throws Exception {
        var event = publish(store, "retry");
        var worker = new PostgresWorker(store, "retry", LEASE, 2, Duration.ofMinutes(5));
        worker.registerHandler("worker.test", ignored -> DeliveryResult.retryableFailure("temporary"));
        var first = worker.dispatchDue(1);
        check(first.rescheduled() == 1, "retry persisted");
        check(store.claim("too-early", LEASE).isEmpty(), "scheduled retry not immediately claimable");
        try (Connection c = connect(); var s = c.prepareStatement(
                "UPDATE eventmesh_events SET next_attempt_at=clock_timestamp()-interval '1 second' WHERE id=?")) {
            s.setObject(1, event.id());
            s.executeUpdate();
        }
        check(worker.dispatchDue(1).deadLettered() == 1, "retry budget exhausted");
        var dead = store.findById(event.id()).orElseThrow();
        check(dead.status() == EventStatus.DEAD_LETTER && dead.attempts() == 2, "dead letter persisted");
        check(store.claim("finished", LEASE).isEmpty(), "terminal events never reclaimed");
    }

    private static void expire(UUID id) throws SQLException {
        try (Connection c = connect(); var s = c.prepareStatement(
                "UPDATE eventmesh_events SET lease_expires_at=clock_timestamp()-interval '1 second' WHERE id=?")) {
            s.setObject(1, id);
            s.executeUpdate();
        }
    }

    private static void check(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
        passed++;
    }
}
