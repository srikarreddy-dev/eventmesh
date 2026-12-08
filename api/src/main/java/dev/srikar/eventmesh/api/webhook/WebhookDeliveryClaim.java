package dev.srikar.eventmesh.api.webhook;

import java.time.Instant;
import java.util.UUID;

public record WebhookDeliveryClaim(UUID id, UUID eventId, UUID subscriptionId,
        String tenantId, String eventType, String payload, Instant eventCreatedAt,
        String endpointUrl, byte[] encryptedSecret, int attempts,
        UUID leaseToken, String leaseOwner, Instant leaseExpiresAt) {
    public WebhookDeliveryClaim {
        encryptedSecret = encryptedSecret.clone();
    }
    @Override public byte[] encryptedSecret() { return encryptedSecret.clone(); }
}
