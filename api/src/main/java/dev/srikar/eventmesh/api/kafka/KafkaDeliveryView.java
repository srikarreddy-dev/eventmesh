package dev.srikar.eventmesh.api.kafka;
import java.time.Instant;
import java.util.UUID;
public record KafkaDeliveryView(UUID id, UUID eventId, KafkaDeliveryStatus status,
        int attempts, Instant nextAttemptAt, String lastError, Instant createdAt) { }
