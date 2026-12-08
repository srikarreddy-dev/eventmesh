package dev.srikar.eventmesh.api.kafka;
import java.time.Instant;
import java.util.UUID;
public record KafkaTarget(UUID id, String tenantId, String topic, String eventType, boolean enabled, Instant createdAt) { }
