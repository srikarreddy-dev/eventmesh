package dev.srikar.eventmesh.api.kafka;

import dev.srikar.eventmesh.EventRecord;
import dev.srikar.eventmesh.EventStatus;
import dev.srikar.eventmesh.PostgresEventStore;
import java.io.IOException;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.api.MethodOrderer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(properties={
        "eventmesh.tenant=api-test-tenant",
        "eventmesh.api-token=integration-test-only-token-123456789",
        "eventmesh.webhook-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
})
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class KafkaTargetIntegrationTest {
    @Autowired KafkaTargetService targets;
    @Autowired KafkaTargetStore targetStore;
    @Autowired PostgresEventStore events;

    @Test @Order(1) void fanOutIsTenantAndEventTypeScoped() {
        var exact=targets.create("api-test-tenant","billing.events","invoice.created");
        var wildcard=targets.create("api-test-tenant","audit.events","*");
        var foreign=targets.create("another-tenant","foreign.events","*");
        Instant now=Instant.now();
        events.publish(new EventRecord(UUID.randomUUID(),"api-test-tenant",UUID.randomUUID().toString(),
                "invoice.created","{\"invoice\":1}",EventStatus.PENDING,0,now,now,null));
        assertEquals(1,targetStore.countDeliveries(exact.id()));
        assertEquals(1,targetStore.countDeliveries(wildcard.id()));
        assertEquals(0,targetStore.countDeliveries(foreign.id()));
        targets.disable("api-test-tenant",exact.id());
        targets.disable("api-test-tenant",wildcard.id());
        targets.disable("another-tenant",foreign.id());
    }

    @Test @Order(2) void workerPublishesStableKeyHeadersAndAcknowledgedState() {
        var target=targets.create("api-test-tenant","billing.worker","invoice.kafka");
        Instant now=Instant.now();
        var event=events.publish(new EventRecord(UUID.randomUUID(),"api-test-tenant",
                UUID.randomUUID().toString(),"invoice.kafka","{\"amount\":99}",
                EventStatus.PENDING,0,now,now,null)).event();
        var topic=new AtomicReference<String>();
        var key=new AtomicReference<String>();
        var body=new AtomicReference<String>();
        var headers=new AtomicReference<Map<String,String>>();
        KafkaTransport fake=(t,k,b,h)->{topic.set(t);key.set(k);body.set(b);headers.set(h);};
        var worker=new KafkaDeliveryWorker(targetStore,fake);
        var summary=worker.dispatchDue("kafka-test",100);
        assertTrue(summary.delivered()>=1);
        assertEquals("billing.worker",topic.get());
        assertEquals(event.id().toString(),key.get());
        assertTrue(body.get().contains(event.id().toString()));
        assertEquals(event.id().toString(),headers.get().get("eventmesh-event-id"));
        var history=targetStore.recentDeliveries("api-test-tenant",target.id(),10);
        assertEquals(KafkaDeliveryStatus.DELIVERED,history.get(0).status());
        assertEquals(1,history.get(0).attempts());
    }

    @Test @Order(3) void failedPublishIsScheduledForRetry() {
        var target=targets.create("api-test-tenant","billing.retry","invoice.kafka.retry");
        Instant now=Instant.now();
        events.publish(new EventRecord(UUID.randomUUID(),"api-test-tenant",
                UUID.randomUUID().toString(),"invoice.kafka.retry","retry",
                EventStatus.PENDING,0,now,now,null));
        KafkaTransport fake=(t,k,b,h)->{throw new IOException("broker unavailable");};
        var worker=new KafkaDeliveryWorker(targetStore,fake);
        var summary=worker.dispatchDue("kafka-retry",100);
        assertTrue(summary.retried()>=1);
        var history=targetStore.recentDeliveries("api-test-tenant",target.id(),10);
        assertEquals(KafkaDeliveryStatus.RETRY_SCHEDULED,history.get(0).status());
        assertEquals(1,history.get(0).attempts());
    }
}
