package dev.srikar.eventmesh.api.webhook;

import dev.srikar.eventmesh.EventRecord;
import dev.srikar.eventmesh.EventStatus;
import dev.srikar.eventmesh.PostgresEventStore;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Order;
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
class WebhookIntegrationTest {
    @Autowired WebhookSubscriptionService subscriptions;
    @Autowired WebhookStore webhookStore;
    @Autowired WebhookSecretCipher cipher;
    @Autowired PostgresEventStore eventStore;

    @Test @Order(1) void newEventsFanOutAndSecretsAreEncrypted() throws Exception {
        var created = subscriptions.create("api-test-tenant",
                "https://hooks.example.com/events", "invoice.created");
        assertEquals(43, created.secret().length());
        var listed = subscriptions.list("api-test-tenant");
        assertTrue(listed.stream().anyMatch(s -> s.id().equals(created.subscription().id())));
        assertEquals(0, webhookStore.countDeliveries(created.subscription().id()));
        Instant now = Instant.now();
        eventStore.publish(new EventRecord(UUID.randomUUID(), "api-test-tenant",
                UUID.randomUUID().toString(), "invoice.created", "{\"id\":42}",
                EventStatus.PENDING, 0, now, now, null));
        assertEquals(1, webhookStore.countDeliveries(created.subscription().id()));
        assertTrue(subscriptions.disable("api-test-tenant", created.subscription().id()));
        assertFalse(subscriptions.disable("api-test-tenant", created.subscription().id()));
        eventStore.publish(new EventRecord(UUID.randomUUID(), "api-test-tenant",
                UUID.randomUUID().toString(), "invoice.created", "second",
                EventStatus.PENDING, 0, now, now, null));
        assertEquals(1, webhookStore.countDeliveries(created.subscription().id()));
    }

    @Test @Order(2) void matchingAndWildcardSubscriptionsAreTenantScoped() {
        var own = subscriptions.create("api-test-tenant",
                "https://hooks.example.com/own", "invoice.created");
        var wildcard = subscriptions.create("api-test-tenant",
                "https://hooks.example.com/all", "*");
        var other = subscriptions.create("other-tenant",
                "https://hooks.example.com/other", "*");
        Instant now = Instant.now();
        eventStore.publish(new EventRecord(UUID.randomUUID(), "api-test-tenant",
                UUID.randomUUID().toString(), "invoice.created", "data",
                EventStatus.PENDING, 0, now, now, null));
        assertEquals(1, webhookStore.countDeliveries(own.subscription().id()));
        assertEquals(1, webhookStore.countDeliveries(wildcard.subscription().id()));
        assertEquals(0, webhookStore.countDeliveries(other.subscription().id()));
        subscriptions.disable("api-test-tenant", own.subscription().id());
        subscriptions.disable("api-test-tenant", wildcard.subscription().id());
        subscriptions.disable("other-tenant", other.subscription().id());
    }

    @Test @Order(3) void workerSignsRequestsAndPersistsSuccessfulDelivery() throws Exception {
        var created = subscriptions.create("api-test-tenant",
                "https://hooks.example.com/signed-" + UUID.randomUUID(), "invoice.signed");
        Instant now = Instant.now();
        var event = eventStore.publish(new EventRecord(UUID.randomUUID(), "api-test-tenant",
                UUID.randomUUID().toString(), "invoice.signed", "{\"invoice\":7}",
                EventStatus.PENDING, 0, now, now, null)).event();
        var captured = new java.util.concurrent.atomic.AtomicReference<Map<String,String>>();
        var fake = (WebhookTransport) (uri, headers, body) -> {
            assertEquals("https", uri.getScheme());
            assertTrue(body.contains(event.id().toString()));
            captured.set(headers);
            return new WebhookTransport.Response(204, java.time.Duration.ZERO);
        };
        var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        var worker = new WebhookDeliveryWorker(webhookStore, cipher, fake, mapper);
        var summary = worker.dispatchDue("integration-worker", 100);
        assertTrue(summary.delivered() >= 1);
        var headers = captured.get();
        assertNotNull(headers);
        long timestamp = Long.parseLong(headers.get("X-EventMesh-Timestamp"));
        byte[] secret = java.util.Base64.getUrlDecoder().decode(created.secret());
        assertEquals(WebhookSigner.sign(secret, timestamp,
                mapper.writeValueAsString(new WebhookDeliveryWorker.Envelope(event.id().toString(),
                        event.tenantId(), event.eventType(), event.payload(), event.createdAt()))),
                headers.get("X-EventMesh-Signature"));
        var history = webhookStore.recentDeliveries("api-test-tenant", created.subscription().id(), 10);
        assertEquals(WebhookDeliveryStatus.DELIVERED, history.get(0).status());
        assertEquals(204, history.get(0).lastStatusCode());
    }

    @Test @Order(4) void retryableHttpResponseIsScheduledAndRecorded() {
        var created = subscriptions.create("api-test-tenant",
                "https://hooks.example.com/retry-" + UUID.randomUUID(), "invoice.retry");
        Instant now = Instant.now();
        eventStore.publish(new EventRecord(UUID.randomUUID(), "api-test-tenant",
                UUID.randomUUID().toString(), "invoice.retry", "retry-payload",
                EventStatus.PENDING, 0, now, now, null));
        var fake = (WebhookTransport) (uri, headers, body) ->
                new WebhookTransport.Response(429, java.time.Duration.ofMinutes(1));
        var worker = new WebhookDeliveryWorker(webhookStore, cipher, fake,
                new com.fasterxml.jackson.databind.ObjectMapper());
        var summary = worker.dispatchDue("retry-worker", 100);
        assertTrue(summary.retried() >= 1);
        var history = webhookStore.recentDeliveries("api-test-tenant", created.subscription().id(), 10);
        assertEquals(WebhookDeliveryStatus.RETRY_SCHEDULED, history.get(0).status());
        assertEquals(429, history.get(0).lastStatusCode());
        assertEquals(1, history.get(0).attempts());
    }

}
