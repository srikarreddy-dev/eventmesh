# Security policy and review scope

EventMesh is an AI-assisted educational portfolio project. v1.0 is a stable local demonstration, not a security-certified or production-supported release. Do not expose the Compose stack to the internet.

## Reviewed controls

- API: configured bearer token, constant-time byte comparison, tenant derived from configuration, bounded request sizes, no-store responses, sanitized framework errors.
- Database: parameterized SQL in reviewed persistence paths; tenant-scoped event access; unique constraints and transactional outbox.
- Webhooks: HTTPS port 443, no userinfo or fragments, restricted DNS names, public IPv4-only DNS resolver, redirect handling disabled, HTTP-client automatic retries disabled in favor of the durable retry scheduler. AES-GCM encrypted signing secrets and HMAC-SHA256 signatures.
- Local deployment: non-root application image, generated ignored credentials, loopback host ports, isolated private Compose network.
- CI: core, PostgreSQL, HTTP API, webhook security tests, real Kafka integration, monitoring and controlled recovery.

## Remaining risks and deployment requirements

This was a targeted source review, not a comprehensive audit, penetration test, secret-history scan or dependency vulnerability scan. DNS/URL filtering is defense in depth, not an egress sandbox. Use explicit destination authorization and network-level egress controls; DNS and remote response behavior can consume resources. Request/socket timeouts are not a strict total deadline. The single configured API identity is not a multi-user authorization system. No TLS or broker authentication on local Compose links, no production secrets manager or automated rotation, no rate limiting, no backup/failover validation, no HA, and no sustained-load evidence. Docker administrators can inspect secrets. The encryption key must be preserved securely to decrypt existing subscriptions. Never store real confidential payloads in the demonstration.

## Reporting

Use the repository's private vulnerability reporting feature if enabled; otherwise contact the maintainer privately. Do not post credentials, exploit details or customer data in public issues. No formal response SLA is promised.
