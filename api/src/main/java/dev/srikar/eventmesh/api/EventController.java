package dev.srikar.eventmesh.api;

import dev.srikar.eventmesh.EventRecord;
import dev.srikar.eventmesh.EventStatus;
import dev.srikar.eventmesh.PostgresEventStore;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.net.URI;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/v1/events")
final class EventController {
    private final PostgresEventStore store;
    private final ApiIdentity identity;
    private final EventMeshMetrics metrics;
    private final EventMeshMetrics metrics;
    EventController(PostgresEventStore store, ApiIdentity identity, EventMeshMetrics metrics) {
        this.store = store;
        this.identity = identity;
        this.metrics = metrics;
    }

    public record PublishRequest(@NotBlank @Size(max=128) String eventType,
                                 @NotNull @Size(max=65536) String payload) { }
    public record EventView(UUID id, String tenantId, String eventType, EventStatus status,
                            int attempts, Instant createdAt, Instant nextAttemptAt) {
        static EventView from(EventRecord event) {
            return new EventView(event.id(), event.tenantId(), event.eventType(), event.status(),
                    event.attempts(), event.createdAt(), event.nextAttemptAt());
        }
    }
    public record PublishResponse(EventView event, boolean duplicate) { }

    @PostMapping(consumes="application/json", produces="application/json")
    ResponseEntity<PublishResponse> publish(@RequestHeader("Idempotency-Key") String key,
                                            @Valid @RequestBody PublishRequest request) {
        if (key.isBlank() || key.length() > 128) throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        Instant now = Instant.now();
        var result = metrics.observe("eventmesh.event.publish", "operation", "publish", () ->
                store.publish(new EventRecord(UUID.randomUUID(), identity.tenant(), key,
                        request.eventType(), request.payload(), EventStatus.PENDING, 0, now, now, null)));
        metrics.eventPublished(result.duplicate());
        EventRecord event = result.event();
        if (result.duplicate() && (!event.eventType().equals(request.eventType())
                || !event.payload().equals(request.payload()))) {
            throw new ResponseStatusException(HttpStatus.CONFLICT);
        }
        return ResponseEntity.status(result.duplicate() ? HttpStatus.OK : HttpStatus.CREATED)
                .location(URI.create("/v1/events/" + event.id()))
                .body(new PublishResponse(EventView.from(event), result.duplicate()));
    }

    @GetMapping("/{id}")
    EventView get(@PathVariable("id") UUID id) {
        return store.findByTenantAndId(identity.tenant(), id).map(EventView::from)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    }

    @GetMapping
    List<EventView> list(@RequestParam(name="status", required=false) EventStatus status,
                         @RequestParam(name="limit", defaultValue="20") int limit) {
        if (limit < 1 || limit > 100) throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        return store.findRecent(identity.tenant(), status, limit).stream().map(EventView::from).toList();
    }
}
