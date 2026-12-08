package dev.srikar.eventmesh.api.webhook;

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
@RequestMapping("/v1/webhook-subscriptions")
public final class WebhookController {
    private final WebhookSubscriptionService service;
    private final WebhookStore store;
    private final ApiIdentity identity;

    public WebhookController(WebhookSubscriptionService service, WebhookStore store, ApiIdentity identity) {
        this.service = service;
        this.store = store;
        this.identity = identity;
    }

    public record CreateRequest(@NotBlank @Size(max=2048) String endpointUrl,
                                @NotBlank @Size(max=128) String eventType) { }
    public record SubscriptionView(UUID id, String endpointUrl, String eventType,
                                   boolean enabled, Instant createdAt) {
        static SubscriptionView from(WebhookSubscription s) {
            return new SubscriptionView(s.id(), s.endpointUrl(), s.eventType(), s.enabled(), s.createdAt());
        }
    }
    public record CreatedResponse(SubscriptionView subscription, String secret) { }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    CreatedResponse create(@Valid @RequestBody CreateRequest request) {
        try {
            var created = service.create(identity.tenant(), request.endpointUrl(), request.eventType());
            return new CreatedResponse(SubscriptionView.from(created.subscription()), created.secret());
        } catch (IllegalArgumentException invalid) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        } catch (DuplicateWebhookSubscriptionException duplicate) {
            throw new ResponseStatusException(HttpStatus.CONFLICT);
        }
    }

    @GetMapping
    List<SubscriptionView> list() {
        return service.list(identity.tenant()).stream().map(SubscriptionView::from).toList();
    }

    @DeleteMapping("/{id}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    void disable(@PathVariable("id") UUID id) {
        if (!service.disable(identity.tenant(), id)) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        }
    }

    @GetMapping("/{id}/deliveries")
    List<WebhookDeliveryView> deliveries(@PathVariable("id") UUID id,
            @RequestParam(name="limit", defaultValue="20") int limit) {
        if (limit < 1 || limit > 100) throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        var owned = service.list(identity.tenant()).stream().anyMatch(s -> s.id().equals(id));
        if (!owned) throw new ResponseStatusException(HttpStatus.NOT_FOUND);
        return store.recentDeliveries(identity.tenant(), id, limit);
    }
}
