package dev.srikar.eventmesh.api;

import java.time.Instant;

/** Shared canonical JSON encoding so webhook and Kafka transports sign/publish identical bytes. */
public final class EventEnvelopeJson {
    private EventEnvelopeJson() { }

    public static String serialize(String id, String tenantId, String eventType,
                                   String payload, Instant createdAt) {
        return "{\"id\":" + quote(id)
                + ",\"tenantId\":" + quote(tenantId)
                + ",\"eventType\":" + quote(eventType)
                + ",\"payload\":" + quote(payload)
                + ",\"createdAt\":" + quote(createdAt.toString()) + "}";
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
}
