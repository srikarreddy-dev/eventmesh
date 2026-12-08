package dev.srikar.eventmesh.api.webhook;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.util.Map;

public interface WebhookTransport {
    record Response(int statusCode, Duration retryAfter) { }
    Response post(URI endpoint, Map<String,String> headers, String body) throws IOException;
}
