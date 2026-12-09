"""Bounded, synthetic HTTP ingestion benchmark for disposable Compose only."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import platform
import subprocess
import time
import uuid

from compose_smoke import ROOT, http


def percentile(samples, fraction):
    return round(sorted(samples)[max(0, math.ceil(len(samples) * fraction) - 1)], 3)


def summarize(rows):
    samples = [row["ms"] for row in rows]
    return {"requests": len(rows), "failed_checks": sum(not row["ok"] for row in rows),
            "p50_ms": percentile(samples, .5), "p95_ms": percentile(samples, .95),
            "p99_ms": percentile(samples, .99)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pairs", type=int, default=100)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--output", type=Path, default=ROOT / "build/reliability/benchmark.json")
    args = parser.parse_args()
    if not 1 <= args.pairs <= 2000 or not 1 <= args.workers <= 32:
        parser.error("pairs must be 1..2000 and workers 1..32")
    run_id = uuid.uuid4().hex

    def request(body, key, expected, original_id=None):
        start = time.perf_counter()
        try:
            status, raw = http("/v1/events", "POST", body, key)
            elapsed = (time.perf_counter() - start) * 1000
            response = json.loads(raw)
            event_id = response["event"]["id"]
            ok = (status == expected and response["duplicate"] == (expected == 200)
                  and (original_id is None or original_id == event_id))
            return {"ms": elapsed, "ok": ok, "status": status}, event_id
        except (OSError, ValueError, KeyError, TypeError):
            return {"ms": (time.perf_counter() - start) * 1000, "ok": False, "status": None}, None

    def pair(i):
        key = f"bench-{run_id}-{i}"
        body = {"eventType": "benchmark." + run_id, "payload": str(i)}
        created, event_id = request(body, key, 201)
        duplicate, _ = request(body, key, 200, event_id)
        duplicate["ok"] = duplicate["ok"] and event_id is not None
        return created, duplicate

    # Warm up without including those requests in measured results.
    for i in range(-5, 0):
        assert all(row["ok"] for row in pair(i)), "warmup failed"
    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        pairs = list(pool.map(pair, range(args.pairs)))
    elapsed = time.perf_counter() - started
    created = [pair[0] for pair in pairs]
    duplicate = [pair[1] for pair in pairs]
    overall = summarize(created + duplicate)
    report = {
        "scope": "synthetic localhost HTTP publish and duplicate requests; no delivery targets",
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "git_commit": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
        "environment": {"platform": platform.platform(), "python": platform.python_version(),
                        "logical_cpus": os.cpu_count(), "github_run_id": os.getenv("GITHUB_RUN_ID")},
        "workload": {"pairs": args.pairs, "workers": args.workers, "warmup_pairs": 5,
                     "client": "Python urllib; one HTTP request at a time per worker"},
        "elapsed_seconds": round(elapsed, 3),
        "requests_per_second": round(overall["requests"] / elapsed, 3),
        "overall": overall, "publish": summarize(created), "duplicate": summarize(duplicate),
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))
    if overall["failed_checks"]:
        raise SystemExit("Benchmark correctness checks failed")


if __name__ == "__main__":
    main()
