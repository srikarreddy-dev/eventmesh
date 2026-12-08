package dev.srikar.eventmesh.api.webhook;

import java.time.Instant;
import java.util.UUID;

public record WebhookDeliveryView(UUID id, UUID eventId, WebhookDeliveryStatus status,
                                  int attempts, Instant nextAttemptAt, Integer lastStatusCode,
                                  String lastError, Instant createdAt) { }
