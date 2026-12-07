package dev.srikar.eventmesh;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;

public final class EventMeshTest {
    private static int passed;

    public static void main(String[] args) throws Exception {
        testIdempotentPublish();
        testRetryThenDelivery();
        testDeadLetterAfterPermanentFailure();
        testJournalRecovery();
        testJournalTruncatesCorruptTail();
        System.out.println("PASS: " + passed + " EventMesh tests");
    }

    private static void testIdempotentPublish() throws Exception {
        var store = new InMemoryEventStore();
        var engine = engine(store, new MutableClock(Instant.parse("2026-01-01T00:00:00Z")), 3);
        var first = engine.publish("tenant-a", "request-1", "invoice.created", "{\"id\":1}");
        var second = engine.publish("tenant-a", "request-1", "invoice.created", "{\"id\":1}");
        check(!first.duplicate() && second.duplicate(), "same tenant/key should be idempotent");
        check(first.event().id().equals(second.event().id()), "duplicate should return original event");
    }

    private static void testRetryThenDelivery() throws Exception {
        var store = new InMemoryEventStore();
        var clock = new MutableClock(Instant.parse("2026-01-01T00:00:00Z"));
        var engine = engine(store, clock, 3);
        int[] calls = {0};
        engine.registerHandler("invoice.created", event -> ++calls[0] == 1
                ? DeliveryResult.retryableFailure("temporary timeout") : DeliveryResult.success());
        var accepted = engine.publish("tenant-a", "request-2", "invoice.created", "payload");
        var first = engine.dispatchDue(10);
        check(first.rescheduled() == 1, "first failure should schedule retry");
        check(store.findById(accepted.event().id()).orElseThrow().status() == EventStatus.RETRY_SCHEDULED,
                "event should be scheduled for retry");
        clock.advance(Duration.ofSeconds(2));
        var second = engine.dispatchDue(10);
        check(second.delivered() == 1, "second attempt should deliver");
        check(calls[0] == 2, "handler should be called twice");
    }

    private static void testDeadLetterAfterPermanentFailure() throws Exception {
        var store = new InMemoryEventStore();
        var engine = engine(store, new MutableClock(Instant.parse("2026-01-01T00:00:00Z")), 3);
        engine.registerHandler("invoice.invalid", event -> DeliveryResult.permanentFailure("invalid schema"));
        var accepted = engine.publish("tenant-a", "request-3", "invoice.invalid", "bad");
        var summary = engine.dispatchDue(10);
        check(summary.deadLettered() == 1, "permanent failure should dead-letter immediately");
        check(store.findById(accepted.event().id()).orElseThrow().status() == EventStatus.DEAD_LETTER,
                "event should be in dead-letter state");
    }

    private static void testJournalRecovery() throws Exception {
        Path journal = Files.createTempFile("eventmesh", ".journal");
        try {
            var store = new JournalEventStore(journal);
            var engine = engine(store, new MutableClock(Instant.parse("2026-01-01T00:00:00Z")), 3);
            var accepted = engine.publish("tenant-b", "request-4", "invoice.created", "payload with | delimiter");
            var recovered = new JournalEventStore(journal);
            var loaded = recovered.findById(accepted.event().id()).orElseThrow();
            check(loaded.payload().equals("payload with | delimiter"), "journal should preserve arbitrary payload text");
            check(recovered.findByIdempotencyKey("tenant-b", "request-4").isPresent(), "idempotency index should rebuild");
        } finally {
            Files.deleteIfExists(journal);
        }
    }


    private static void testJournalTruncatesCorruptTail() throws Exception {
        Path journal = Files.createTempFile("eventmesh-corrupt", ".journal");
        try {
            var store = new JournalEventStore(journal);
            var engine = engine(store, new MutableClock(Instant.parse("2026-01-01T00:00:00Z")), 3);
            var accepted = engine.publish("tenant-c", "request-5", "invoice.created", "first");
            Files.writeString(journal, "torn-record\n", java.nio.file.StandardOpenOption.APPEND);
            var recovered = new JournalEventStore(journal);
            check(recovered.findById(accepted.event().id()).isPresent(), "valid journal prefix should recover");
            var nextEngine = engine(recovered, new MutableClock(Instant.parse("2026-01-01T00:00:01Z")), 3);
            nextEngine.publish("tenant-c", "request-6", "invoice.created", "second");
            var reopened = new JournalEventStore(journal);
            check(reopened.findByIdempotencyKey("tenant-c", "request-6").isPresent(),
                    "journal should accept and recover writes after truncating a damaged tail");
        } finally {
            Files.deleteIfExists(journal);
        }
    }

    private static EventMeshEngine engine(EventStore store, Clock clock, int maxAttempts) {
        return new EventMeshEngine(store, clock, maxAttempts, Duration.ofSeconds(2));
    }

    private static void check(boolean condition, String message) {
        if (!condition) throw new AssertionError(message);
        passed++;
    }

    private static final class MutableClock extends Clock {
        private Instant now;
        MutableClock(Instant now) { this.now = now; }
        void advance(Duration duration) { now = now.plus(duration); }
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return this; }
        @Override public Instant instant() { return now; }
    }
}
