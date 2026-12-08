package dev.srikar.eventmesh.api.webhook;

import java.net.URI;
import java.util.Base64;
import java.util.List;
import java.util.UUID;
import org.springframework.stereotype.Service;

@Service
public final class WebhookSubscriptionService {
    public record Created(WebhookSubscription subscription, String secret) { }
    private final WebhookStore store;
    private final WebhookSecretCipher cipher;

    public WebhookSubscriptionService(WebhookStore store, WebhookSecretCipher cipher) {
        this.store = store;
        this.cipher = cipher;
    }

    public Created create(String tenant, String endpoint, String eventType) {
        URI uri = WebhookUrlPolicy.validate(endpoint);
        if (eventType == null || eventType.isBlank() || eventType.length() > 128
                || (!eventType.equals("*") && !eventType.matches("[A-Za-z0-9._:-]+"))) {
            throw new IllegalArgumentException("invalid event type");
        }
        byte[] secret = WebhookSecretCipher.newSecret();
        var subscription = store.create(tenant, uri.toASCIIString(), eventType, cipher.encrypt(secret))
                .orElseThrow(() -> new IllegalStateException("subscription already exists"));
        return new Created(subscription, WebhookSecretCipher.encodeForDisplay(secret));
    }

    public List<WebhookSubscription> list(String tenant) { return store.list(tenant); }
    public boolean disable(String tenant, UUID id) { return store.disable(tenant, id); }
}
