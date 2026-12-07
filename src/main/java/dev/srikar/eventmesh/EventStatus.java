package dev.srikar.eventmesh;

public enum EventStatus {
    PENDING,
    RETRY_SCHEDULED,
    DELIVERED,
    DEAD_LETTER
}
