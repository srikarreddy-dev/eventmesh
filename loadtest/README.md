# EventMesh load-test harness

Requires k6 and a disposable EventMesh v0.7 deployment with PostgreSQL migrations 001–005 applied. Never run against production: the script creates persistent test events.

    EVENTMESH_URL=http://127.0.0.1:8080 EVENTMESH_API_TOKEN=<token> k6 run loadtest/eventmesh.js

The scenario ramps from 1 to 10 and then 25 virtual users before ramping down. It checks event creation, idempotent duplicate requests and recent-event reads. Thresholds are a 1% maximum request failure rate, p95 under 800ms and 99% checks passing. These are initial guardrails, not measured performance claims. Record environment details and commit SHA for every benchmark. Compare p50/p95/p99, throughput, error rate, PostgreSQL CPU/IO, connection pool and EventMesh backlog gauges. Tune thresholds only after establishing a repeatable baseline.
