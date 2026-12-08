package dev.srikar.eventmesh.api.webhook;

import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.URI;
import java.net.UnknownHostException;
import java.util.List;
import java.util.Locale;

/** HTTPS-only URL policy and public IPv4 destination enforcement. */
public final class WebhookUrlPolicy {
    private static final List<String> RESERVED_SUFFIXES = List.of(
            ".localhost", ".local", ".internal", ".home.arpa", ".test", ".invalid",
            ".example", ".onion", ".arpa");

    private WebhookUrlPolicy() { }

    public static URI validate(String value) {
        try {
            if (value == null || value.length() > 2048) throw new IllegalArgumentException("invalid webhook URL");
            URI uri = URI.create(value);
            String host = uri.getHost();
            if (!"https".equalsIgnoreCase(uri.getScheme()) || host == null || uri.getUserInfo() != null
                    || uri.getFragment() != null || (uri.getPort() != -1 && uri.getPort() != 443)) {
                throw new IllegalArgumentException("webhook URL must be HTTPS on port 443 without userinfo or fragment");
            }
            String candidate = host.toLowerCase(Locale.ROOT);
            final String normalized = candidate.endsWith(".")
                    ? candidate.substring(0, candidate.length() - 1) : candidate;
            if (!normalized.contains(".") || normalized.matches("[0-9.]+") || normalized.contains(":")
                    || RESERVED_SUFFIXES.stream().anyMatch(normalized::endsWith)) {
                throw new IllegalArgumentException("webhook hostname must be a public DNS name");
            }
            if (!normalized.matches("[a-z0-9.-]+") || normalized.startsWith(".")
                    || normalized.contains("..") || normalized.endsWith("-")) {
                throw new IllegalArgumentException("invalid webhook hostname");
            }
            return uri;
        } catch (IllegalArgumentException error) {
            throw error;
        }
    }

    /** Called by the HTTP client's DNS resolver; returned addresses are the ones it connects to. */
    public static InetAddress[] resolvePublicIpv4(String host) throws UnknownHostException {
        InetAddress[] addresses = InetAddress.getAllByName(host);
        if (addresses.length == 0) throw new UnknownHostException("no address records");
        for (InetAddress address : addresses) {
            if (!(address instanceof Inet4Address) || !isPublicIpv4(address.getAddress())) {
                throw new UnsafeWebhookDestinationException("webhook DNS resolved to a non-public or unsupported address");
            }
        }
        return addresses;
    }

    private static boolean isPublicIpv4(byte[] b) {
        long ip = ((long)(b[0] & 255) << 24) | ((long)(b[1] & 255) << 16)
                | ((long)(b[2] & 255) << 8) | (b[3] & 255L);
        return !in(ip, 0x00000000L, 8) && !in(ip, 0x0A000000L, 8)
                && !in(ip, 0x64400000L, 10) && !in(ip, 0x7F000000L, 8)
                && !in(ip, 0xA9FE0000L, 16) && !in(ip, 0xAC100000L, 12)
                && !in(ip, 0xC0000000L, 24) && !in(ip, 0xC0000200L, 24)
                && !in(ip, 0xC0586300L, 24) && !in(ip, 0xC0A80000L, 16)
                && !in(ip, 0xC6120000L, 15) && !in(ip, 0xC6336400L, 24)
                && !in(ip, 0xCB007100L, 24) && !in(ip, 0xE0000000L, 4)
                && !in(ip, 0xF0000000L, 4);
    }

    private static boolean in(long address, long network, int prefix) {
        long mask = prefix == 0 ? 0 : (0xFFFFFFFFL << (32 - prefix)) & 0xFFFFFFFFL;
        return (address & mask) == network;
    }
}
