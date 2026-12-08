package dev.srikar.eventmesh.api.webhook;

public final class DuplicateWebhookSubscriptionException extends RuntimeException {
    public DuplicateWebhookSubscriptionException() { super("subscription already exists"); }
}
