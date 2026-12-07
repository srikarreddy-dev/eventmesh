package dev.srikar.eventmesh;

import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;

public final class EventMeshCli {
    private EventMeshCli() { }

    public static void main(String[] args) throws Exception {
        if (args.length < 1) {
            System.err.println("Usage: eventmesh <journal-file>");
            System.exit(2);
        }
        JournalEventStore store = new JournalEventStore(Path.of(args[0]));
        EventMeshEngine engine = new EventMeshEngine(store, Clock.systemUTC(), 5, Duration.ofSeconds(2));
        engine.registerHandler("demo.notification", event -> {
            System.out.printf("Delivered event %s for tenant %s: %s%n",
                    event.id(), event.tenantId(), event.payload());
            return DeliveryResult.success();
        });
        if (args.length >= 5 && "publish".equals(args[1])) {
            PublishResult result = engine.publish(args[2], args[3], "demo.notification", args[4]);
            System.out.printf("%s event %s%n", result.duplicate() ? "Duplicate" : "Accepted", result.event().id());
        }
        DispatchSummary summary = engine.dispatchDue(100);
        System.out.printf("Dispatch cycle: attempted=%d delivered=%d retry=%d dead-letter=%d%n",
                summary.attempted(), summary.delivered(), summary.rescheduled(), summary.deadLettered());
    }
}
