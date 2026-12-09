# Reproduce the portfolio demonstration

Use a disposable local Docker environment (Compose v2, Python 3.9+, recommended 6 GB available RAM).

```bash
git clone https://github.com/srikarreddy-dev/eventmesh.git
cd eventmesh
python scripts/devstack.py up
python scripts/compose_smoke.py
python scripts/reliability_smoke.py
python scripts/benchmark_http.py --pairs 100 --workers 8
```

On systems where Python is named python3, use that command instead. The scripts generate local credentials and read the API token from the ignored .env file. Never record or share that file.

Show the three PASS messages: authentication/idempotency and real broker consumption; 24 concurrent requests resolving to one event; queued delivery surviving worker outage and API restart. The benchmark produces build/reliability/benchmark.json with measured latency and correctness. Compare with [historical results](benchmarks.md).

Open Grafana at http://127.0.0.1:3000 (admin, password in local .env) and the provisioned EventMesh dashboard. Metrics may need a scrape interval before updating. The OTLP collector logs trace summaries; there is no persistent tracing UI. Explain why core and destination statuses differ. For clean-up:

```bash
python scripts/devstack.py down
```

This preserves data and credentials. Do not run smoke or benchmark scripts against a shared or production environment. No public deployment, production traffic or live webhook delivery is needed for this demonstration.
