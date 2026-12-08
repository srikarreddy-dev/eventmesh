package dev.srikar.eventmesh;

/** Counts handler invocations and successfully persisted outcomes; lost leases are separate. */
public record WorkerSummary(int attempted, int delivered, int rescheduled,
                            int deadLettered, int lostLeases) { }
