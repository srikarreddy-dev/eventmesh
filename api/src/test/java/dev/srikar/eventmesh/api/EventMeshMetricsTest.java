package dev.srikar.eventmesh.api;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.ObservationRegistry;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class EventMeshMetricsTest {
    @Test void recordsLowCardinalityCountersTimersAndObservations() {
        var registry = new SimpleMeterRegistry();
        var metrics = new EventMeshMetrics(registry, ObservationRegistry.create());
        metrics.eventPublished(false);
        metrics.eventPublished(true);
        metrics.replay(false);
        metrics.delivery("webhook", "delivered", 204, 5_000_000);
        assertEquals("ok", metrics.observe("eventmesh.test.operation", "operation", "unit-test", () -> "ok"));
        assertEquals(1.0, registry.get("eventmesh.events.published").tag("result", "accepted").counter().count());
        assertEquals(1.0, registry.get("eventmesh.events.published").tag("result", "duplicate").counter().count());
        assertEquals(1.0, registry.get("eventmesh.replays").tag("result", "created").counter().count());
        assertEquals(1.0, registry.get("eventmesh.delivery.attempts")
                .tag("destination", "webhook").tag("outcome", "delivered")
                .tag("status_class", "2xx").counter().count());
        assertEquals(1, registry.get("eventmesh.delivery.duration")
                .tag("destination", "webhook").tag("outcome", "delivered").timer().count());
        registry.close();
    }
}
