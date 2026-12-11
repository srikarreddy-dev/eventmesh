package dev.srikar.eventmesh.api;

import dev.srikar.eventmesh.EventStatus;
import java.time.Instant;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/v1/events")
public final class ReplayController {
    private final ReplayService replays;
    private final ApiIdentity identity;
    public ReplayController(ReplayService replays, ApiIdentity identity) {
        this.replays = replays; this.identity = identity;
    }
    public record ReplayResponse(UUID replayRequestId, UUID sourceEventId, UUID replayEventId,
            String eventType, EventStatus status, Instant createdAt, boolean duplicate) { }
    @GetMapping("/{id}/replay-preview")
    ReplayService.ReplayPreview preview(@PathVariable("id") UUID id) {
        try {
            return replays.preview(identity.tenant(), id);
        } catch (ReplayNotFoundException missing) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        }
    }

    @GetMapping("/{id}/delivery-summary")
    ReplayService.DeliverySummary deliverySummary(@PathVariable("id") UUID id) {
        try {
            return replays.deliverySummary(identity.tenant(), id);
        } catch (ReplayNotFoundException missing) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        }
    }

    @GetMapping("/{id}/replay-history")
    ReplayService.ReplayHistory history(@PathVariable("id") UUID id,
            @RequestParam(defaultValue="20") int limit) {
        try {
            return replays.history(identity.tenant(), id, limit);
        } catch (IllegalArgumentException invalid) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        } catch (ReplayNotFoundException missing) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        }
    }

    @PostMapping("/{id}/replay")
    ResponseEntity<ReplayResponse> replay(@PathVariable("id") UUID id,
            @RequestHeader("Idempotency-Key") String key) {
        try {
            ReplayResult result = replays.replay(identity.tenant(), id, key);
            var event = result.replayEvent();
            var body = new ReplayResponse(result.replayRequestId(), result.sourceEventId(),
                    event.id(), event.eventType(), event.status(), event.createdAt(), result.duplicate());
            return ResponseEntity.status(result.duplicate() ? HttpStatus.OK : HttpStatus.CREATED).body(body);
        } catch (IllegalArgumentException invalid) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        } catch (ReplayNotFoundException missing) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        } catch (ReplayConflictException conflict) {
            throw new ResponseStatusException(HttpStatus.CONFLICT);
        }
    }
}
