package dev.srikar.eventmesh.api.webhook;

import java.util.Base64;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class WebhookSecurityTest {
    @Test void acceptsOnlyConstrainedHttpsUrls() {
        assertEquals("https://hooks.example.com/events",
                WebhookUrlPolicy.validate("https://hooks.example.com/events").toString());
        for (String value : new String[] {
                "http://hooks.example.com/events", "https://localhost/hook",
                "https://service.local/hook", "https://127.0.0.1/hook",
                "https://10.0.0.1/hook", "https://hooks.example.com:8443/hook",
                "https://user:pass@hooks.example.com/hook", "https://hooks.example.com/hook#frag",
                "https://host.example.com.attacker.invalid/hook"
        }) assertThrows(IllegalArgumentException.class, () -> WebhookUrlPolicy.validate(value), value);
    }

    @Test void rejectsPrivateAndUnsupportedDnsAddresses() throws Exception {
        assertThrows(UnsafeWebhookDestinationException.class,
                () -> WebhookUrlPolicy.resolvePublicIpv4("127.0.0.1"));
        assertThrows(UnsafeWebhookDestinationException.class,
                () -> WebhookUrlPolicy.resolvePublicIpv4("10.0.0.1"));
        assertThrows(UnsafeWebhookDestinationException.class,
                () -> WebhookUrlPolicy.resolvePublicIpv4("169.254.169.254"));
        assertTrue(WebhookUrlPolicy.resolvePublicIpv4("8.8.8.8").length > 0);
    }

    @Test void aesGcmProtectsSecretAndDetectsTampering() throws Exception {
        var environment = new org.springframework.mock.env.MockEnvironment()
                .withProperty("eventmesh.webhook-encryption-key",
                        Base64.getEncoder().encodeToString(new byte[32]));
        var cipher = new WebhookSecretCipher(environment);
        byte[] secret = WebhookSecretCipher.newSecret();
        byte[] encrypted = cipher.encrypt(secret);
        assertNotEquals(Base64.getEncoder().encodeToString(secret),
                Base64.getEncoder().encodeToString(encrypted));
        assertArrayEquals(secret, cipher.decrypt(encrypted));
        encrypted[encrypted.length - 1] ^= 1;
        assertThrows(java.security.GeneralSecurityException.class, () -> cipher.decrypt(encrypted));
    }

    @Test void retryAfterIsBoundedAndUsesOneClockInstant() {
        var now = java.time.Instant.parse("2026-01-01T00:00:00Z");
        var hour = java.time.Duration.ofHours(1);
        var zero = java.time.Duration.ZERO;
        assertEquals(java.time.Duration.ofSeconds(30), WebhookHttpTransport.parseRetryAfter("30", now));
        assertEquals(zero, WebhookHttpTransport.parseRetryAfter("-1", now));
        assertEquals(hour, WebhookHttpTransport.parseRetryAfter("99999", now));
        assertEquals(java.time.Duration.ofSeconds(45),
                WebhookHttpTransport.parseRetryAfter("Thu, 1 Jan 2026 00:00:45 GMT", now));
        assertEquals(zero, WebhookHttpTransport.parseRetryAfter("Wed, 31 Dec 2025 23:59:59 GMT", now));
        assertEquals(hour, WebhookHttpTransport.parseRetryAfter("Thu, 1 Jan 2026 02:00:00 GMT", now));
        assertEquals(zero, WebhookHttpTransport.parseRetryAfter("invalid", now));
    }

    @Test void signatureBindsTimestampAndExactBody() {
        byte[] secret = new byte[32];
        String body = "{\"event\":\"created\"}";
        String signature = WebhookSigner.sign(secret, 100, body);
        assertTrue(signature.matches("t=100,v1=[0-9a-f]{64}"));
        assertNotEquals(signature, WebhookSigner.sign(secret, 101, body));
        assertNotEquals(signature, WebhookSigner.sign(secret, 100, body + " "));
    }
}
