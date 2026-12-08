package dev.srikar.eventmesh.api.webhook;

public enum WebhookDeliveryStatus {
    PENDING, RETRY_SCHEDULED, DELIVERED, DEAD_LETTER
}
