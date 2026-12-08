package dev.srikar.eventmesh.api.webhook;

import java.time.Instant;
import java.util.UUID;

public record WebhookSubscription(UUID id, String tenantId, String endpointUrl,
                                  String eventType, boolean enabled, Instant createdAt) { }
