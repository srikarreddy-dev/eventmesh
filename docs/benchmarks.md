# Measured HTTP ingestion baseline

Two successful CI runs on 9 December 2026, before v1.0. Both used a GitHub-hosted Linux runner (4 logical CPUs, Python 3.14.4), local Docker Compose, 8 concurrent urllib clients, five warmup pairs excluded, and 100 measured publish/duplicate pairs. No matching delivery targets. These figures are copied from workflow log JSON, not estimated.

| Metric | PR #9 verification | Main after merge |
|---|---:|---:|
| Requests | 200 | 200 |
| Failed correctness checks | 0 | 0 |
| Elapsed seconds (rounded) | 0.473 | 0.530 |
| Requests/s | 422.524 | 377.263 |
| Overall p50 ms | 17.960 | 18.730 |
| Overall p95 ms | 30.982 | 33.823 |
| Overall p99 ms | 35.116 | 39.349 |
| Publish p95 ms | 32.073 | 36.393 |
| Duplicate p95 ms | 26.383 | 29.668 |

- [PR run 48286322357](https://github.com/srikarreddy-dev/eventmesh/actions/runs/48286322357), checkout merge commit `219e12da09e07081bceb2d11012021b637035941`.
- [Main run 48287259570](https://github.com/srikarreddy-dev/eventmesh/actions/runs/48287259570), commit `5f0ebbe16a8595231ade004ffe9eb51ffccaa523`.

The reports are also stored in Actions artifacts for their retention period. Run `python scripts/benchmark_http.py --pairs 100 --workers 8` against a disposable local stack to reproduce the workload. See [reliability methodology](reliability.md).

Interpretation: this is a sub-second synthetic measurement of HTTP ingestion and duplicate handling, not sustained capacity, external delivery throughput, saturation, high availability or a production SLA. Shared runner performance varies; publish and duplicate requests are different operations. No comparison against another product is implied. A future performance study should use longer runs, multiple repetitions, resource measurements, varied concurrency and matching delivery targets.
