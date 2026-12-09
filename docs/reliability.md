# Reliability and benchmark evidence

Run only against a disposable localhost Compose deployment, with generated local credentials:

    python scripts/devstack.py up
    python scripts/compose_smoke.py
    python scripts/reliability_smoke.py
    python scripts/benchmark_http.py --pairs 100 --workers 8

The reliability smoke exercises 24 concurrent requests for one idempotency key (exactly one HTTP 201, 23 HTTP 200 responses, one event identity), a conflicting payload (HTTP 409), and recovery of a queued Kafka delivery while its worker is stopped. It restarts the API while the worker remains offline, checks the persisted event and duplicate response, then starts the worker and verifies the actual Kafka message and database acknowledgement.

Existing PostgreSQL unit/integration tests exercise expired lease reclamation, stale-token fencing, retries, and dead letters. The Compose test is a controlled worker outage, not an in-flight process kill or a database failure. It does not establish exactly-once external side effects.

## Benchmark

For archived historical CI results, see [benchmark evidence](benchmarks.md).

The standard-library HTTP benchmark measures 100 publish/duplicate pairs at up to eight concurrent clients after five warmup pairs. It uses unique keys per run, checks every response and duplicate identity, and writes a JSON report containing UTC time, Git commit, runner environment, wall-clock request rate, and nearest-rank p50/p95/p99 latencies separately for creation and duplicate requests.

GitHub Actions runs the benchmark after the Compose reliability checks and uploads the report as the eventmesh-http-benchmark artifact. Reports are measurements from that particular CI run, not service-level guarantees. CI gates correctness rather than absolute latency, because shared runner capacity varies. The original k6 harness remains available for longer workloads.

The benchmark measures HTTP ingestion with no matching delivery destinations, not end-to-end Kafka or webhook throughput. It includes HTTP client overhead, local networking and database work, and creates persistent test records. It does not measure sustained capacity, saturation, failover, production hardware, or resource utilization. Compare only equivalent workloads and environments; record multiple runs before drawing performance conclusions.

Stop with python scripts/devstack.py down. Only remove volumes if deliberately resetting a disposable stack.
