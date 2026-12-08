package dev.srikar.eventmesh.api.kafka;
public final class DuplicateKafkaTargetException extends RuntimeException {
    public DuplicateKafkaTargetException() { super("Kafka target already exists"); }
}
