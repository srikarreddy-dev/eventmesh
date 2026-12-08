package dev.srikar.eventmesh.api;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.springframework.stereotype.Component;

@Component
public final class EventMeshMetrics {
    private final MeterRegistry meters;
    private final ObservationRegistry observations;
    public EventMeshMetrics(MeterRegistry meters, ObservationRegistry observations) {
        this.meters = meters; this.observations = observations;
    }
    public void eventPublished(boolean duplicate) {
        meters.counter("eventmesh.events.published", "result", duplicate ? "duplicate" : "accepted").increment();
    }
    public void replay(boolean duplicate) {
        meters.counter("eventmesh.replays", "result", duplicate ? "duplicate" : "created").increment();
    }
    public void delivery(String destination, String outcome, Integer statusCode, long elapsedNanos) {
        String statusClass = statusCode == null ? "none" : (statusCode / 100) + "xx";
        meters.counter("eventmesh.delivery.attempts", "destination", destination,
                "outcome", outcome, "status_class", statusClass).increment();
        Timer.builder("eventmesh.delivery.duration").tag("destination", destination)
                .tag("outcome", outcome).register(meters)
                .record(Math.max(0, elapsedNanos), TimeUnit.NANOSECONDS);
    }
    public <T> T observe(String name, String key, String value, Supplier<T> operation) {
        return Observation.createNotStarted(name, observations)
                .lowCardinalityKeyValue(key, value).observe(operation);
    }
}
