package dev.srikar.eventmesh.api.kafka;
import java.time.Instant;
import java.util.UUID;
public record KafkaDeliveryClaim(UUID id, UUID eventId, UUID targetId, String tenantId,
        String eventType, String payload, Instant eventCreatedAt, String topic,
        int attempts, UUID leaseToken, String leaseOwner, Instant leaseExpiresAt) { }
