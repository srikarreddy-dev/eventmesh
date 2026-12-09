# Interview study guide

Use this guide to understand, run and explain the code personally. This repository is AI-assisted; do not represent it as professional production experience or independent work if that is inaccurate.

| Question | Concepts to explain and demonstrate |
|---|---|
| Why an outbox? | Atomic business state/event publication; external delivery happens asynchronously. |
| How does idempotency work? | Tenant + key constraint, one creation, duplicate response, conflict on changed payload. |
| How do workers coordinate? | SKIP LOCKED, expiry, fencing token, conditional completion. |
| Is delivery exactly once? | No; ambiguous send/ack failures can cause duplicates. Consumer idempotency is needed. |
| What does replay mean? | Explicit audited redelivery; distinguish retry, replay, and duplicate publication. |
| Why not retry in the HTTP client? | Centralize retry decisions in persisted worker state; still no guarantee against ambiguous network effects. |
| How do you protect webhooks? | HTTPS restrictions, DNS checks, disabled redirects, AES-GCM, HMAC, external egress controls. |
| What did the reliability test prove? | Controlled outage and API restart, not host loss or an in-flight kill. |
| What does the benchmark measure? | Short localhost ingestion workload; read the report, explain percentiles, avoid production claims. |
| How would you scale it? | Measure bottlenecks, bound queues, handle retention, add observability, rate limiting, tenancy, HA and deployment controls. |

Practice by running the demo, tracing one event through source and SQL, modifying a test and predicting the result, and explaining one design tradeoff without reading this page.
