package dev.srikar.eventmesh;

public record PublishResult(EventRecord event, boolean duplicate) { }
