package dev.srikar.eventmesh.api;

import dev.srikar.eventmesh.EventRecord;
import dev.srikar.eventmesh.EventStatus;
import dev.srikar.eventmesh.PostgresEventStore;
import dev.srikar.eventmesh.api.kafka.KafkaTargetService;
import dev.srikar.eventmesh.api.kafka.KafkaTargetStore;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(properties={
        "eventmesh.tenant=api-test-tenant",
        "eventmesh.api-token=integration-test-only-token-123456789",
        "eventmesh.webhook-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
})
class ReplayIntegrationTest {
    @Autowired ReplayService replays;
    @Autowired PostgresEventStore events;
    @Autowired KafkaTargetService targets;
    @Autowired KafkaTargetStore targetStore;

    @Test void replayCreatesNewIdentityPreservesPayloadAndFansOutOnce() {
        Instant now=Instant.now();
        var original=events.publish(new EventRecord(UUID.randomUUID(),"api-test-tenant",
                UUID.randomUUID().toString(),"invoice.replayed","{\"invoice\":\"R-1\"}",
                EventStatus.PENDING,0,now,now,null)).event();
        var target=targets.create("api-test-tenant","replay.events","invoice.replayed");
        var first=replays.replay("api-test-tenant",original.id(),"replay-request-001");
        assertFalse(first.duplicate());
        assertNotEquals(original.id(),first.replayEvent().id());
        assertEquals(original.payload(),first.replayEvent().payload());
        assertEquals(original.eventType(),first.replayEvent().eventType());
        assertEquals(EventStatus.PENDING,first.replayEvent().status());
        assertEquals(1,targetStore.countDeliveries(target.id()));
        var second=replays.replay("api-test-tenant",original.id(),"replay-request-001");
        assertTrue(second.duplicate());
        assertEquals(first.replayEvent().id(),second.replayEvent().id());
        assertEquals(1,targetStore.countDeliveries(target.id()));
        var otherSource=events.publish(new EventRecord(UUID.randomUUID(),"api-test-tenant",
                UUID.randomUUID().toString(),"invoice.replayed","other",EventStatus.PENDING,0,now,now,null)).event();
        assertThrows(ReplayConflictException.class,
                ()->replays.replay("api-test-tenant",otherSource.id(),"replay-request-001"));
        targets.disable("api-test-tenant",target.id());
    }

    @Test void previewCountsMatchingEnabledTargetsWithoutPublishing() {
        String tenant = "preview-" + UUID.randomUUID();
        Instant now = Instant.now();
        var original = events.publish(new EventRecord(UUID.randomUUID(), tenant,
                UUID.randomUUID().toString(), "preview.event", "private-payload",
                EventStatus.PENDING, 0, now, now, null)).event();
        var exact = targets.create(tenant, "preview.exact", "preview.event");
        var wildcard = targets.create(tenant, "preview.wildcard", "*");
        targets.create(tenant, "preview.other", "other.event");
        var disabled = targets.create(tenant, "preview.disabled", "preview.event");
        targets.disable(tenant, disabled.id());
        targets.create("foreign-" + UUID.randomUUID(), "preview.foreign", "preview.event");
        var preview = replays.preview(tenant, original.id());
        assertEquals(original.id(), preview.sourceEventId());
        assertEquals("preview.event", preview.eventType());
        assertEquals(0L, preview.webhookTargets());
        assertEquals(2L, preview.kafkaTargets());
        var strict = new ReplayService.ReplayPolicy(1, "ops", 2, 0, 1, true);
        var review = replays.reviewReplay(tenant, original.id(), strict);
        assertFalse(review.passed());
        assertFalse(review.replayAuthorized());
        assertEquals(java.util.List.of("kafka_limit"), review.findings());
        var relaxed = new ReplayService.ReplayPolicy(1, "ops", 3, 0, 2, true);
        assertTrue(replays.reviewReplay(tenant, original.id(), relaxed).passed());
        var evidence = replays.replayEvidence(tenant, original.id(), strict);
        assertEquals(evidence, replays.replayEvidence(tenant, original.id(), strict));
        assertNotEquals(evidence.sha256(), replays.replayEvidence(tenant, original.id(), relaxed).sha256());
        assertFalse(evidence.review().replayAuthorized());
        assertEquals(0, targetStore.countDeliveries(exact.id()));
        assertThrows(ReplayNotFoundException.class,
                () -> replays.replayEvidence("foreign-tenant", original.id(), strict));
        assertThrows(ReplayNotFoundException.class,
                () -> replays.reviewReplay("foreign-tenant", original.id(), relaxed));
        assertThrows(IllegalArgumentException.class,
                () -> new ReplayService.ReplayPolicy(2, "ops", 1, 0, 0, true));
        assertEquals(preview, replays.preview(tenant, original.id()));
        assertEquals(0, targetStore.countDeliveries(exact.id()));
        assertEquals(0, targetStore.countDeliveries(wildcard.id()));
        assertThrows(ReplayNotFoundException.class,
                () -> replays.preview("foreign-tenant", original.id()));
        assertThrows(ReplayNotFoundException.class,
                () -> replays.preview(tenant, UUID.randomUUID()));
    }

    @Test void deliverySummaryReportsOnlyOwnedDestinationCounts() {
        String tenant = "summary-" + UUID.randomUUID();
        Instant now = Instant.now();
        var original = events.publish(new EventRecord(UUID.randomUUID(), tenant,
                UUID.randomUUID().toString(), "summary.event", "private-payload",
                EventStatus.PENDING, 0, now, now, null)).event();
        assertTrue(replays.deliverySummary(tenant, original.id()).counts().isEmpty());
        var target = targets.create(tenant, "summary.exact", "summary.event");
        targets.create("foreign-" + UUID.randomUUID(), "summary.foreign", "summary.event");
        var replayed = replays.replay(tenant, original.id(), "summary-" + UUID.randomUUID());
        var summary = replays.deliverySummary(tenant, replayed.replayEvent().id());
        assertEquals(replayed.replayEvent().id(), summary.eventId());
        assertEquals(1, summary.counts().size());
        assertEquals("kafka", summary.counts().get(0).channel());
        assertEquals(1L, summary.counts().get(0).count());
        assertEquals(1, targetStore.countDeliveries(target.id()));
        assertThrows(ReplayNotFoundException.class,
                () -> replays.deliverySummary("foreign-tenant", replayed.replayEvent().id()));
        assertThrows(ReplayNotFoundException.class,
                () -> replays.deliverySummary(tenant, UUID.randomUUID()));
        targets.disable(tenant, target.id());
    }

    @Test void replayHistoryIsBoundedAndTenantScoped() {
        String tenant = "history-" + UUID.randomUUID();
        Instant now = Instant.now();
        var original = events.publish(new EventRecord(UUID.randomUUID(), tenant,
                UUID.randomUUID().toString(), "history.event", "private-payload",
                EventStatus.PENDING, 0, now, now, null)).event();
        assertTrue(replays.history(tenant, original.id(), 20).entries().isEmpty());
        var first = replays.replay(tenant, original.id(), "history-first");
        var second = replays.replay(tenant, original.id(), "history-second");
        var all = replays.history(tenant, original.id(), 20);
        assertEquals(2, all.entries().size());
        assertFalse(all.truncated());
        assertTrue(all.entries().stream().anyMatch(row -> row.requestId().equals(first.replayRequestId())));
        assertTrue(all.entries().stream().anyMatch(row -> row.replayEventId().equals(second.replayEvent().id())));
        assertEquals(1, replays.history(tenant, original.id(), 1).entries().size());
        assertTrue(replays.history(tenant, original.id(), 1).truncated());
        assertThrows(ReplayNotFoundException.class,
                () -> replays.history("foreign-tenant", original.id(), 20));
        assertThrows(IllegalArgumentException.class, () -> replays.history(tenant, original.id(), 101));
    }

    @Test void replayCannotCrossTenantBoundary() {
        Instant now=Instant.now();
        var foreign=events.publish(new EventRecord(UUID.randomUUID(),"foreign-tenant",
                UUID.randomUUID().toString(),"private.event","private",
                EventStatus.PENDING,0,now,now,null)).event();
        assertThrows(ReplayNotFoundException.class,
                ()->replays.replay("api-test-tenant",foreign.id(),"cross-tenant-replay"));
    }
}
