package dev.srikar.eventmesh.api;
public final class ReplayNotFoundException extends RuntimeException {
    public ReplayNotFoundException() { super("source event not found"); }
}
