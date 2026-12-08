package dev.srikar.eventmesh.api;
import dev.srikar.eventmesh.EventRecord;
import java.util.UUID;
public record ReplayResult(UUID replayRequestId, UUID sourceEventId, EventRecord replayEvent, boolean duplicate) { }
