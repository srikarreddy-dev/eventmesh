package dev.srikar.eventmesh.api.kafka;

import dev.srikar.eventmesh.api.EventEnvelopeJson;
import dev.srikar.eventmesh.api.EventMeshMetrics;
import org.springframework.beans.factory.annotation.Autowired;
import dev.srikar.eventmesh.api.EventMeshMetrics;
import org.springframework.beans.factory.annotation.Autowired;
import java.time.Duration;
import java.util.Map;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name="eventmesh.kafka.enabled", havingValue="true")
public final class KafkaDeliveryWorker {
    private static final int MAX_ATTEMPTS = 8;
    private static final Duration LEASE = Duration.ofSeconds(20);
    private final KafkaTargetStore store;
    private final KafkaTransport transport;
    private final EventMeshMetrics metrics;
    public KafkaDeliveryWorker(KafkaTargetStore store, KafkaTransport transport) {
        this(store, transport, null);
    }
    @Autowired
    public KafkaDeliveryWorker(KafkaTargetStore store, KafkaTransport transport, EventMeshMetrics metrics) {
        this.store = store; this.transport = transport; this.metrics = metrics;
    }
    public record Summary(int attempted, int delivered, int retried, int deadLettered, int lostLeases) { }
    public Summary dispatchDue(String owner, int limit) {
        if (limit < 1 || limit > 500) throw new IllegalArgumentException("limit must be 1..500");
        int attempted=0, delivered=0, retried=0, dead=0, lost=0;
        for (int i=0; i<limit; i++) {
            var optional=store.claim(owner, LEASE);
            if (optional.isEmpty()) break;
            KafkaDeliveryClaim claim=optional.get(); attempted++;
            long started=System.nanoTime();
            Outcome outcome=metrics==null?send(claim):metrics.observe(
                    "eventmesh.kafka.delivery","destination","kafka",()->send(claim));
            if(metrics!=null) metrics.delivery("kafka",outcome.status().name().toLowerCase(),
                    null,System.nanoTime()-started);
            if (outcome.status()==KafkaDeliveryStatus.RETRY_SCHEDULED && claim.attempts()+1>=MAX_ATTEMPTS)
                outcome=Outcome.dead("Kafka retry budget exhausted");
            if(metrics!=null) metrics.delivery("kafka",outcome.status().name().toLowerCase(),null,
                    System.nanoTime()-started);
            if (!store.complete(claim,outcome.status(),outcome.delay(),outcome.error())) { lost++; continue; }
            switch(outcome.status()) {
                case DELIVERED -> delivered++;
                case RETRY_SCHEDULED -> retried++;
                case DEAD_LETTER -> dead++;
                default -> throw new IllegalStateException("unexpected Kafka delivery outcome");
            }
            if (Thread.currentThread().isInterrupted()) break;
        }
        return new Summary(attempted,delivered,retried,dead,lost);
    }
    private Outcome send(KafkaDeliveryClaim claim) {
        String body=EventEnvelopeJson.serialize(claim.eventId().toString(),claim.tenantId(),
                claim.eventType(),claim.payload(),claim.eventCreatedAt());
        var headers=Map.of("eventmesh-event-id",claim.eventId().toString(),
                "eventmesh-tenant-id",claim.tenantId(),"eventmesh-event-type",claim.eventType(),
                "eventmesh-delivery-id",claim.id().toString());
        try {
            transport.publish(claim.topic(),claim.eventId().toString(),body,headers);
            return Outcome.delivered();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            return Outcome.retry(delay(claim.attempts()),"Kafka publish interrupted");
        } catch (Exception failure) {
            return Outcome.retry(delay(claim.attempts()),failure.getClass().getSimpleName());
        }
    }
    private static Duration delay(int attempts) {
        return Duration.ofSeconds(Math.min(3600,5L << Math.min(9,attempts)));
    }
    private record Outcome(KafkaDeliveryStatus status,Duration delay,String error) {
        static Outcome delivered(){return new Outcome(KafkaDeliveryStatus.DELIVERED,Duration.ZERO,null);}
        static Outcome retry(Duration d,String e){return new Outcome(KafkaDeliveryStatus.RETRY_SCHEDULED,d,e);}
        static Outcome dead(String e){return new Outcome(KafkaDeliveryStatus.DEAD_LETTER,Duration.ZERO,e);}
    }
}
