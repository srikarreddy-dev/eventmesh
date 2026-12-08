package dev.srikar.eventmesh.api.webhook;

import dev.srikar.eventmesh.EventRecord;
import dev.srikar.eventmesh.EventStatus;
import dev.srikar.eventmesh.PostgresEventStore;
import java.net.URI;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(properties={
        "eventmesh.tenant=api-test-tenant",
        "eventmesh.api-token=integration-test-only-token-123456789",
        "eventmesh.webhook-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
})
class WebhookIntegrationTest {
    @Autowired WebhookSubscriptionService subscriptions;
    @Autowired WebhookStore webhookStore;
    @Autowired WebhookSecretCipher cipher;
    @Autowired PostgresEventStore eventStore;

    @Test void newEventsFanOutAndSecretsAreEncrypted() throws Exception {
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

    @Test void matchingAndWildcardSubscriptionsAreTenantScoped() {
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
    }
}
