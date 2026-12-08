package dev.srikar.eventmesh.api;

import dev.srikar.eventmesh.EventRecord;
import dev.srikar.eventmesh.EventStatus;
import dev.srikar.eventmesh.PostgresEventStore;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(webEnvironment=SpringBootTest.WebEnvironment.RANDOM_PORT, properties={
        "eventmesh.tenant=api-test-tenant",
        "eventmesh.api-token=integration-test-only-token-123456789",
        "eventmesh.webhook-encryption-key=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        "server.address=127.0.0.1"
})
class ApiIntegrationTest {
    private static final String TOKEN = "integration-test-only-token-123456789";
    private static final String BODY = "{\"eventType\":\"invoice.created\",\"payload\":\"example\"}";
    @LocalServerPort int port;
    @Autowired PostgresEventStore store;
    private final HttpClient client = HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();

    private HttpResponse<String> request(String method, String path, String token, String key, String body)
            throws Exception {
        var builder = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + path))
                .timeout(java.time.Duration.ofSeconds(15));
        if (token != null) builder.header("Authorization", "Bearer " + token);
        if (key != null) builder.header("Idempotency-Key", key);
        if (body != null) builder.header("Content-Type", "application/json");
        builder.method(method, body == null ? HttpRequest.BodyPublishers.noBody()
                : HttpRequest.BodyPublishers.ofString(body));
        return client.send(builder.build(), HttpResponse.BodyHandlers.ofString());
    }

    @Test void publishReplayConflictAndLookup() throws Exception {
        String key = UUID.randomUUID().toString();
        var first = request("POST", "/v1/events", TOKEN, key, BODY);
        assertEquals(201, first.statusCode(), first.body());
        String location = first.headers().firstValue("Location").orElseThrow();
        var again = request("POST", "/v1/events", TOKEN, key, BODY);
        assertEquals(200, again.statusCode(), again.body());
        assertEquals(location, again.headers().firstValue("Location").orElseThrow());
        assertTrue(again.body().contains("\"duplicate\":true"));
        assertEquals(409, request("POST", "/v1/events", TOKEN, key, BODY.replace("example", "changed")).statusCode());
        var found = request("GET", location, TOKEN, null, null);
        assertEquals(200, found.statusCode());
        assertTrue(found.body().contains("PENDING"));
        assertFalse(found.body().contains("\"payload\""));
        assertEquals("example", store.findByIdempotencyKey("api-test-tenant", key).orElseThrow().payload());
    }

    @Test void authorizationAndTenantIsolation() throws Exception {
        assertEquals(401, request("GET", "/v1/events", null, null, null).statusCode());
        assertEquals(401, request("GET", "/v1/events", "wrong", null, null).statusCode());
        Instant now = Instant.now();
        var other = store.publish(new EventRecord(UUID.randomUUID(), "different-tenant",
                UUID.randomUUID().toString(), "hidden.type", "secret", EventStatus.PENDING, 0, now, now, null)).event();
        assertEquals(404, request("GET", "/v1/events/" + other.id(), TOKEN, null, null).statusCode());
        var own = request("GET", "/v1/events?status=PENDING&limit=100", TOKEN, null, null);
        assertEquals(200, own.statusCode());
        assertFalse(own.body().contains(other.id().toString()));
    }

    @Test void malformedAndOversizedRequests() throws Exception {
        assertEquals(400, request("POST", "/v1/events", TOKEN, null, BODY).statusCode());
        assertEquals(400, request("POST", "/v1/events", TOKEN, "invalid", "{\"eventType\":\" \"}").statusCode());
        assertEquals(400, request("POST", "/v1/events", TOKEN, "invalid", "{bad").statusCode());
        assertEquals(400, request("POST", "/v1/events", TOKEN, "invalid",
                "{\"eventType\":\"invoice\",\"payload\":\"x\",\"tenantId\":\"foreign\"}").statusCode());
        assertEquals(413, request("POST", "/v1/events", TOKEN, "large", "x".repeat(1_000_001)).statusCode());
        assertEquals(400, request("GET", "/v1/events?limit=101", TOKEN, null, null).statusCode());
        assertEquals(400, request("GET", "/v1/events/not-a-uuid", TOKEN, null, null).statusCode());
    }

    @Test void healthAndContract() throws Exception {
        assertEquals(200, request("GET", "/health/live", null, null, null).statusCode());
        assertEquals(200, request("GET", "/health/ready", null, null, null).statusCode());
        var contract = request("GET", "/openapi.yaml", null, null, null);
        assertEquals(200, contract.statusCode());
        assertTrue(contract.body().contains("openapi: 3.1.0"));
    }
    @Test void webhookSubscriptionApiReturnsSecretOnlyOnce() throws Exception {
        String endpoint = "https://hooks.example.com/api-" + UUID.randomUUID();
        var created = request("POST", "/v1/webhook-subscriptions", TOKEN, null,
                "{\"endpointUrl\":\"" + endpoint + "\",\"eventType\":\"invoice.created\"}");
        assertEquals(201, created.statusCode(), created.body());
        assertTrue(created.body().contains("\"secret\":"));
        String id = created.body().split("\"id\":\"")[1].split("\"")[0];
        var listed = request("GET", "/v1/webhook-subscriptions", TOKEN, null, null);
        assertEquals(200, listed.statusCode());
        assertFalse(listed.body().contains("\"secret\""));
        assertEquals(204, request("DELETE", "/v1/webhook-subscriptions/" + id, TOKEN, null, null).statusCode());
    }

    @Test void kafkaTargetApiCreatesListsAndDisables() throws Exception {
        var created = request("POST", "/v1/kafka-targets", TOKEN, null,
                "{\"topic\":\"api.billing.events\",\"eventType\":\"invoice.created\"}");
        assertEquals(201, created.statusCode(), created.body());
        String id = created.body().split("\"id\":\"")[1].split("\"")[0];
        var listed = request("GET", "/v1/kafka-targets", TOKEN, null, null);
        assertEquals(200, listed.statusCode());
        assertTrue(listed.body().contains(id));
        assertEquals(204, request("DELETE", "/v1/kafka-targets/" + id, TOKEN, null, null).statusCode());
    }

    @Test void replayApiIsIdempotentAndTenantScoped() throws Exception {
        Instant now = Instant.now();
        var source = store.publish(new EventRecord(UUID.randomUUID(), "api-test-tenant",
                UUID.randomUUID().toString(), "api.replay", "{\"v\":1}",
                EventStatus.PENDING, 0, now, now, null)).event();
        var first = request("POST", "/v1/events/" + source.id() + "/replay", TOKEN,
                "api-replay-001", null);
        assertEquals(201, first.statusCode(), first.body());
        String replayId = first.body().split("\"replayEventId\":\"")[1].split("\"")[0];
        assertNotEquals(source.id().toString(), replayId);
        var again = request("POST", "/v1/events/" + source.id() + "/replay", TOKEN,
                "api-replay-001", "{}");
        assertEquals(200, again.statusCode(), again.body());
        assertTrue(again.body().contains(replayId));
        var other = store.publish(new EventRecord(UUID.randomUUID(), "api-test-tenant",
                UUID.randomUUID().toString(), "api.replay", "other",
                EventStatus.PENDING, 0, now, now, null)).event();
        assertEquals(409, request("POST", "/v1/events/" + other.id() + "/replay", TOKEN,
                "api-replay-001", "{}").statusCode());
        var foreign = store.publish(new EventRecord(UUID.randomUUID(), "foreign-tenant",
                UUID.randomUUID().toString(), "api.replay", "private",
                EventStatus.PENDING, 0, now, now, null)).event();
        assertEquals(404, request("POST", "/v1/events/" + foreign.id() + "/replay", TOKEN,
                "api-replay-foreign", null).statusCode());
    }

    @Test void prometheusEndpointIsAuthenticatedAndExportsBacklogGauges() throws Exception {
        assertEquals(401, request("GET", "/actuator/prometheus", null, null, null).statusCode());
        var metrics = request("GET", "/actuator/prometheus", TOKEN, null, null);
        assertEquals(200, metrics.statusCode(), metrics.body());
        assertTrue(metrics.body().contains("eventmesh_delivery_backlog"));
    }

}
