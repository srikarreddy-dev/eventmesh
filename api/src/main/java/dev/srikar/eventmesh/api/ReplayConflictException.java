package dev.srikar.eventmesh.api;
public final class ReplayConflictException extends RuntimeException {
    public ReplayConflictException() { super("replay idempotency key already used for another source event"); }
}
