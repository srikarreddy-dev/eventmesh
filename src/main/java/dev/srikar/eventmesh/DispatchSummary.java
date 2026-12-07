package dev.srikar.eventmesh;

public record DispatchSummary(int attempted, int delivered, int rescheduled, int deadLettered) { }
