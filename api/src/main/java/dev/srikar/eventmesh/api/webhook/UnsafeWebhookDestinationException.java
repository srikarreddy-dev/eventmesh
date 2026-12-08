package dev.srikar.eventmesh.api.webhook;

import java.net.UnknownHostException;

public final class UnsafeWebhookDestinationException extends UnknownHostException {
    public UnsafeWebhookDestinationException(String message) { super(message); }
}
