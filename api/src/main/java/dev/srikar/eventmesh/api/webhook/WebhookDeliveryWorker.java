package dev.srikar.eventmesh.api.webhook;

import java.io.IOException;
import java.net.URI;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import org.springframework.stereotype.Component;
import dev.srikar.eventmesh.api.EventEnvelopeJson;
import dev.srikar.eventmesh.api.EventMeshMetrics;
import org.springframework.beans.factory.annotation.Autowired;
import dev.srikar.eventmesh.api.EventMeshMetrics;
import org.springframework.beans.factory.annotation.Autowired;

@Component
public final class WebhookDeliveryWorker {
    private static final int MAX_ATTEMPTS = 8;
    private static final Duration LEASE = Duration.ofSeconds(20);
    private final WebhookStore store;
    private final WebhookSecretCipher cipher;
    private final WebhookTransport transport;
    private final EventMeshMetrics metrics;

    public WebhookDeliveryWorker(WebhookStore store, WebhookSecretCipher cipher, WebhookTransport transport) {
        this(store, cipher, transport, null);
    }

    @Autowired
    public WebhookDeliveryWorker(WebhookStore store, WebhookSecretCipher cipher,
                                 WebhookTransport transport, EventMeshMetrics metrics) {
        this.store = store;
        this.cipher = cipher;
        this.transport = transport;
        this.metrics = metrics;
    }

    public record Summary(int attempted, int delivered, int retried, int deadLettered, int lostLeases) { }

    public Summary dispatchDue(String owner, int limit) {
        if (limit < 1 || limit > 500) throw new IllegalArgumentException("limit must be 1..500");
        int attempted = 0, delivered = 0, retried = 0, dead = 0, lost = 0;
        for (int i = 0; i < limit; i++) {
            var optional = store.claim(owner, LEASE);
            if (optional.isEmpty()) break;
            WebhookDeliveryClaim claim = optional.get();
            attempted++;
            long started = System.nanoTime();
            Outcome outcome = metrics == null ? send(claim)
                    : metrics.observe("eventmesh.webhook.delivery", "destination", "webhook", () -> send(claim));
            if (metrics != null) metrics.delivery("webhook", outcome.status().name().toLowerCase(),
                    outcome.httpStatus(), System.nanoTime() - started);
            if (outcome.status() == WebhookDeliveryStatus.RETRY_SCHEDULED
                    && claim.attempts() + 1 >= MAX_ATTEMPTS) {
                outcome = Outcome.dead(outcome.httpStatus(), "retry budget exhausted");
            }
            if(metrics!=null) metrics.delivery("webhook",outcome.status().name().toLowerCase(),
                    outcome.httpStatus(),System.nanoTime()-started);
            if (!store.complete(claim, outcome.status(), outcome.delay(),
                    outcome.httpStatus(), outcome.error())) {
                lost++;
                continue;
            }
            switch (outcome.status()) {
                case DELIVERED -> delivered++;
                case RETRY_SCHEDULED -> retried++;
                case DEAD_LETTER -> dead++;
                default -> throw new IllegalStateException("unexpected webhook outcome");
            }
        }
        return new Summary(attempted, delivered, retried, dead, lost);
    }

    private Outcome send(WebhookDeliveryClaim claim) {
        Integer status = null;
        try {
            byte[] secret = cipher.decrypt(claim.encryptedSecret());
            String body = EventEnvelopeJson.serialize(claim.eventId().toString(), claim.tenantId(),
                    claim.eventType(), claim.payload(), claim.eventCreatedAt());
            long timestamp = Instant.now().getEpochSecond();
            var headers = Map.of(
                    "Content-Type", "application/json",
                    "X-EventMesh-Delivery", claim.id().toString(),
                    "X-EventMesh-Event", claim.eventId().toString(),
                    "X-EventMesh-Timestamp", Long.toString(timestamp),
                    "X-EventMesh-Signature", WebhookSigner.sign(secret, timestamp, body));
            var response = transport.post(URI.create(claim.endpointUrl()), headers, body);
            status = response.statusCode();
            if (status >= 200 && status < 300) return Outcome.delivered(status);
            boolean retryable = status == 408 || status == 425 || status == 429 || status >= 500;
            return retryable ? Outcome.retry(status, delay(claim.attempts(), response.retryAfter()),
                    "HTTP " + status) : Outcome.dead(status, "HTTP " + status);
        } catch (UnsafeWebhookDestinationException unsafe) {
            return Outcome.dead(status, "unsafe webhook destination");
        } catch (GeneralSecurityException permanent) {
            return Outcome.dead(status, "webhook preparation failed");
        } catch (IOException transientFailure) {
            return Outcome.retry(status, delay(claim.attempts(), Duration.ZERO),
                    transientFailure.getClass().getSimpleName());
        } catch (RuntimeException failure) {
            return Outcome.retry(status, delay(claim.attempts(), Duration.ZERO),
                    failure.getClass().getSimpleName());
        }
    }

    private static Duration delay(int attempts, Duration retryAfter) {
        long seconds = Math.min(3600, 5L << Math.min(9, attempts));
        Duration exponential = Duration.ofSeconds(seconds);
        return retryAfter.compareTo(exponential) > 0
                ? (retryAfter.compareTo(Duration.ofHours(1)) > 0 ? Duration.ofHours(1) : retryAfter)
                : exponential;
    }

    private record Outcome(WebhookDeliveryStatus status, Duration delay,
                           Integer httpStatus, String error) {
        static Outcome delivered(int code) {
            return new Outcome(WebhookDeliveryStatus.DELIVERED, Duration.ZERO, code, null);
        }
        static Outcome retry(Integer code, Duration delay, String error) {
            return new Outcome(WebhookDeliveryStatus.RETRY_SCHEDULED, delay, code, error);
        }
        static Outcome dead(Integer code, String error) {
            return new Outcome(WebhookDeliveryStatus.DEAD_LETTER, Duration.ZERO, code, error);
        }
    }
}
