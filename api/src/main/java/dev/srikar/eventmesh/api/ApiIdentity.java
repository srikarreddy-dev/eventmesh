package dev.srikar.eventmesh.api;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

/** One configured tenant and token per service instance. */
@Component
public final class ApiIdentity {
    private final String tenant;
    private final byte[] expected;

    public ApiIdentity(Environment environment) {
        String tenant = environment.getProperty("eventmesh.tenant", "");
        String token = environment.getProperty("eventmesh.api-token", "");
        if (tenant.isBlank() || tenant.length() > 128 || token.length() < 32
                || token.length() > 256 || !token.matches("[A-Za-z0-9._~-]+")) {
            throw new IllegalArgumentException("Configure a tenant and a 32-256 character API token");
        }
        this.tenant = tenant;
        this.expected = ("Bearer " + token).getBytes(StandardCharsets.UTF_8);
    }

    public String tenant() { return tenant; }

    boolean accepts(String authorization) {
        return authorization != null && MessageDigest.isEqual(expected,
                authorization.getBytes(StandardCharsets.UTF_8));
    }
}
