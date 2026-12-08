package dev.srikar.eventmesh.api.kafka;

import dev.srikar.eventmesh.api.ApiIdentity;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/v1/kafka-targets")
public final class KafkaTargetController {
    private final KafkaTargetService service;
    private final KafkaTargetStore store;
    private final ApiIdentity identity;
    public KafkaTargetController(KafkaTargetService service, KafkaTargetStore store, ApiIdentity identity) {
        this.service = service; this.store = store; this.identity = identity;
    }
    public record CreateRequest(@NotBlank @Size(max=249) String topic,
                                @NotBlank @Size(max=128) String eventType) { }
    public record TargetView(UUID id, String topic, String eventType, boolean enabled, Instant createdAt) {
        static TargetView from(KafkaTarget t) {
            return new TargetView(t.id(), t.topic(), t.eventType(), t.enabled(), t.createdAt());
        }
    }
    @PostMapping @ResponseStatus(HttpStatus.CREATED)
    TargetView create(@Valid @RequestBody CreateRequest request) {
        try { return TargetView.from(service.create(identity.tenant(), request.topic(), request.eventType())); }
        catch (IllegalArgumentException invalid) { throw new ResponseStatusException(HttpStatus.BAD_REQUEST); }
        catch (DuplicateKafkaTargetException duplicate) { throw new ResponseStatusException(HttpStatus.CONFLICT); }
    }
    @GetMapping
    List<TargetView> list() { return service.list(identity.tenant()).stream().map(TargetView::from).toList(); }
    @DeleteMapping("/{id}") @ResponseStatus(HttpStatus.NO_CONTENT)
    void disable(@PathVariable("id") UUID id) {
        if (!service.disable(identity.tenant(), id)) throw new ResponseStatusException(HttpStatus.NOT_FOUND);
    }
    @GetMapping("/{id}/deliveries")
    List<KafkaDeliveryView> deliveries(@PathVariable("id") UUID id,
            @RequestParam(name="limit", defaultValue="20") int limit) {
        if (limit < 1 || limit > 100) throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        boolean owned = service.list(identity.tenant()).stream().anyMatch(t -> t.id().equals(id));
        if (!owned) throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        return store.recentDeliveries(identity.tenant(), id, limit);
    }
}
