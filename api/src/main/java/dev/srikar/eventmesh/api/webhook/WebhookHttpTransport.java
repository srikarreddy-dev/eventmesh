package dev.srikar.eventmesh.api.webhook;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Map;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.io.entity.StringEntity;
import org.apache.hc.core5.util.Timeout;
import org.springframework.stereotype.Component;

@Component
public final class WebhookHttpTransport implements WebhookTransport, AutoCloseable {
    private final CloseableHttpClient client;

    public WebhookHttpTransport() {
        var connectionManager = PoolingHttpClientConnectionManagerBuilder.create()
                .setDnsResolver(new PublicIpv4DnsResolver())
                .setDefaultConnectionConfig(ConnectionConfig.custom()
                        .setConnectTimeout(Timeout.ofSeconds(3))
                        .setSocketTimeout(Timeout.ofSeconds(5)).build())
                .build();
        var requestConfig = RequestConfig.custom()
                .setConnectionRequestTimeout(Timeout.ofSeconds(2))
                .setResponseTimeout(Timeout.ofSeconds(5)).build();
        client = HttpClients.custom().setConnectionManager(connectionManager)
                .setDefaultRequestConfig(requestConfig).disableRedirectHandling().build();
    }

    @Override
    public Response post(URI endpoint, Map<String,String> headers, String body) throws IOException {
        WebhookUrlPolicy.validate(endpoint.toString());
        HttpPost request = new HttpPost(endpoint);
        request.setEntity(new StringEntity(body, ContentType.create("application/json", StandardCharsets.UTF_8)));
        headers.forEach(request::setHeader);
        return client.execute(request, response -> {
            int status = response.getCode();
            var retry = response.getFirstHeader("Retry-After");
            return new Response(status, retry == null ? Duration.ZERO : parseRetryAfter(retry.getValue()));
        });
    }

    private static Duration parseRetryAfter(String value) {
        try {
            long seconds = Long.parseLong(value.trim());
            return Duration.ofSeconds(Math.max(0, Math.min(seconds, 3600)));
        } catch (NumberFormatException ignored) {
            try {
                Instant at = ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant();
                return Duration.between(Instant.now(), at).isNegative()
                        ? Duration.ZERO : Duration.between(Instant.now(), at).compareTo(Duration.ofHours(1)) > 0
                        ? Duration.ofHours(1) : Duration.between(Instant.now(), at);
            } catch (DateTimeParseException invalid) { return Duration.ZERO; }
        }
    }

    @Override public void close() throws IOException { client.close(); }
}
