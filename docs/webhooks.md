# Signed webhook delivery (v0.5)

Apply migrations 001 through 005 in order. The API needs EVENTMESH_WEBHOOK_ENCRYPTION_KEY: base64 encoding of exactly 32 random bytes. Keep it in a secret manager, back it up securely, and never commit it. Losing or rotating this key without re-encrypting subscription secrets makes existing subscriptions undeliverable. No automatic key rotation is implemented.

Create a subscription with POST /v1/webhook-subscriptions using endpointUrl and eventType. The endpoint must use HTTPS on port 443, contain no userinfo or fragment, and use a public DNS hostname (no literal IPs, local suffixes or reserved suffixes). Use '*' to receive all event types. The signing secret is returned once; copy it into the receiver's secret store. Listing never returns it again. DELETE disables a subscription; it does not erase its delivery history. Subscriptions only receive events published after the subscription is created.

New event rows and matching per-subscription delivery rows are inserted in the same PostgreSQL transaction. Delivery uses independent leases and attempts per destination. A worker is a separate process:

    gradle :api:bootRun --args='--spring.main.web-application-type=none --eventmesh.webhook-worker.enabled=true'

The worker sends POST JSON with X-EventMesh-Delivery, X-EventMesh-Event, X-EventMesh-Timestamp and X-EventMesh-Signature. The signature is `t=<unix-seconds>,v1=<hex HMAC-SHA256>` over the exact UTF-8 bytes of `<timestamp>.<request-body>`. Verify using constant-time comparison, reject timestamps outside a short replay window (for example five minutes), and persist delivery IDs to make receiver processing idempotent. Do not parse and reserialize JSON before signature verification.

2xx marks delivery successful. 408, 425, 429 and 5xx are retried with capped exponential backoff; Retry-After is honored up to one hour. Other 4xx and 3xx responses are dead-lettered. Connect timeout is three seconds; response timeout is five seconds; redirects are disabled. Network failures retry. Attempts are capped at eight. Delivery is at-least-once: a receiver may see the same delivery more than once, especially if it processes a request but its response is lost. There is no exactly-once external side effect. The event replay endpoint creates a new event identity and fans out to currently enabled webhook subscriptions; it does not retry only one historical webhook delivery.

SSRF controls are intentionally restrictive. The HTTP client uses a custom DNS resolver and connects only to globally routable IPv4 answers; mixed/private DNS answers and IPv6 are rejected. DNS is resolved by the connection manager rather than checked separately and then resolved again. Redirects are disabled, HTTPS only, and port 443 only. This is not a substitute for network egress firewalling; deploy workers in a restricted egress network and review DNS/endpoint changes. Public DNS names that resolve to IPv6-only destinations are unsupported in this version.

Secrets are encrypted at rest with AES-256-GCM and a unique nonce. The encryption key is external configuration; database access alone should not reveal signing secrets. The current design has no envelope/KMS key rotation, per-tenant key management or delivery concurrency tuning. Event replay republishes an event as a new identity and fans it out to currently enabled webhook subscriptions; it is not a replay of an individual prior delivery. Delivery response bodies are not stored; only status codes and bounded error summaries are retained.

Run `gradle --no-daemon :api:test :api:bootJar` against a disposable PostgreSQL 16 database after applying migrations 001–005. Never use a production database for integration tests.
