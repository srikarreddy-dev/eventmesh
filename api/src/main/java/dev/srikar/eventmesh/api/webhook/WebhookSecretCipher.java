package dev.srikar.eventmesh.api.webhook;

import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Base64;
import javax.crypto.Cipher;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;

@Component
public final class WebhookSecretCipher {
    private static final int NONCE_BYTES = 12;
    private final SecretKeySpec key;
    private final SecureRandom random = new SecureRandom();

    public WebhookSecretCipher(Environment environment) {
        String encoded = environment.getProperty("eventmesh.webhook-encryption-key", "");
        byte[] raw;
        try { raw = Base64.getDecoder().decode(encoded); }
        catch (IllegalArgumentException e) { throw new IllegalArgumentException("Webhook encryption key must be base64", e); }
        if (raw.length != 32) throw new IllegalArgumentException("Webhook encryption key must decode to exactly 32 bytes");
        key = new SecretKeySpec(raw, "AES");
        Arrays.fill(raw, (byte) 0);
    }

    public byte[] encrypt(byte[] plaintext) {
        byte[] nonce = new byte[NONCE_BYTES];
        random.nextBytes(nonce);
        try {
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.ENCRYPT_MODE, key, new GCMParameterSpec(128, nonce));
            byte[] encrypted = cipher.doFinal(plaintext);
            byte[] output = new byte[nonce.length + encrypted.length];
            System.arraycopy(nonce, 0, output, 0, nonce.length);
            System.arraycopy(encrypted, 0, output, nonce.length, encrypted.length);
            return output;
        } catch (GeneralSecurityException e) { throw new IllegalStateException("Webhook secret encryption failed", e); }
    }

    public byte[] decrypt(byte[] ciphertext) throws GeneralSecurityException {
        if (ciphertext == null || ciphertext.length < NONCE_BYTES + 16) {
            throw new GeneralSecurityException("invalid encrypted webhook secret");
        }
        byte[] nonce = Arrays.copyOfRange(ciphertext, 0, NONCE_BYTES);
        byte[] encrypted = Arrays.copyOfRange(ciphertext, NONCE_BYTES, ciphertext.length);
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(Cipher.DECRYPT_MODE, key, new GCMParameterSpec(128, nonce));
        return cipher.doFinal(encrypted);
    }

    public static byte[] newSecret() {
        byte[] bytes = new byte[32];
        new SecureRandom().nextBytes(bytes);
        return bytes;
    }

    public static String encodeForDisplay(byte[] secret) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(secret);
    }
}
