package dev.srikar.eventmesh.api.webhook;

import java.io.IOException;
import java.net.URI;
import java.security.GeneralSecurityException;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import org.springframework.stereotype.Component;

@Component
public final class WebhookDeliveryWorker {
    private static final int MAX_ATTEMPTS = 8;
    private static final Duration LEASE = Duration.ofSeconds(20);
    private final WebhookStore store;
    private final WebhookSecretCipher cipher;
    private final WebhookTransport transport;

    public WebhookDeliveryWorker(WebhookStore store, WebhookSecretCipher cipher,
                                 WebhookTransport transport) {
        this.store = store;
        this.cipher = cipher;
        this.transport = transport;
    }

    public record Envelope(String id, String tenantId, String eventType, String payload, Instant createdAt) { }
    public record Summary(int attempted, int delivered, int retried, int deadLettered, int lostLeases) { }

    public Summary dispatchDue(String owner, int limit) {
        if (limit < 1 || limit > 500) throw new IllegalArgumentException("limit must be 1..500");
        int attempted = 0, delivered = 0, retried = 0, dead = 0, lost = 0;
        for (int i = 0; i < limit; i++) {
            var optional = store.claim(owner, LEASE);
            if (optional.isEmpty()) break;
            WebhookDeliveryClaim claim = optional.get();
            attempted++;
            Outcome outcome = send(claim);
            if (outcome.status() == WebhookDeliveryStatus.RETRY_SCHEDULED
                    && claim.attempts() + 1 >= MAX_ATTEMPTS) {
                outcome = Outcome.dead(outcome.httpStatus(), "retry budget exhausted");
            }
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
            String body = serialize(new Envelope(claim.eventId().toString(), claim.tenantId(),
                    claim.eventType(), claim.payload(), claim.eventCreatedAt()));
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

    /** Small deterministic JSON encoder; the signed bytes are exactly those sent on the wire. */
    static String serialize(Envelope event) {
        return "{\"id\":" + quote(event.id())
                + ",\"tenantId\":" + quote(event.tenantId())
                + ",\"eventType\":" + quote(event.eventType())
                + ",\"payload\":" + quote(event.payload())
                + ",\"createdAt\":" + quote(event.createdAt().toString()) + "}";
    }

    private static String quote(String value) {
        StringBuilder out = new StringBuilder(value.length() + 2).append('"');
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\b' -> out.append("\\b");
                case '\f' -> out.append("\\f");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> {
                    if (c < 0x20) {
                        String hex = Integer.toHexString(c);
                        out.append("\\u").append("0".repeat(4 - hex.length())).append(hex);
                    } else out.append(c);
                }
            }
        }
        return out.append('"').toString();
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
