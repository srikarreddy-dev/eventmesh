"""Reliability checks against a disposable local Compose stack only."""
from concurrent.futures import ThreadPoolExecutor
import json
import subprocess
import uuid

from compose_smoke import ROOT, http, kafka, eventually


def compose(*args):
    subprocess.run(["docker", "compose", *args], cwd=ROOT, check=True, timeout=120)


def concurrent_idempotency():
    key = "race-" + uuid.uuid4().hex
    body = {"eventType": "reliability.race", "payload": "same payload"}
    with ThreadPoolExecutor(max_workers=12) as pool:
        replies = list(pool.map(lambda _: http("/v1/events", "POST", body, key), range(24)))
    statuses = [status for status, _ in replies]
    assert statuses.count(201) == 1 and statuses.count(200) == 23, statuses
    results = [json.loads(raw) for _, raw in replies]
    ids = {result["event"]["id"] for result in results}
    assert len(ids) == 1, ids
    assert sum(not result["duplicate"] for result in results) == 1
    status, _ = http("/v1/events", "POST", {**body, "payload": "changed"}, key)
    assert status == 409, status
    print("PASS: 24 concurrent publishes, one creation, one event identity, conflicting payload rejected")


def outage_and_recovery():
    topic = "recovery-" + uuid.uuid4().hex
    kafka("/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:9092",
          "--create", "--topic", topic, "--partitions", "1", "--replication-factor", "1")
    status, raw = http("/v1/kafka-targets", "POST", {"topic": topic, "eventType": topic})
    assert status == 201, (status, raw)
    target = json.loads(raw)["id"]
    body = {"eventType": topic, "payload": "survives worker outage"}
    key = "recovery-" + uuid.uuid4().hex
    compose("stop", "kafka-worker")
    try:
        status, raw = http("/v1/events", "POST", body, key)
        assert status == 201, (status, raw)
        event = json.loads(raw)["event"]["id"]

        def deliveries():
            status, raw = http("/v1/kafka-targets/" + target + "/deliveries")
            assert status == 200, (status, raw)
            return [row for row in json.loads(raw) if row["eventId"] == event]

        rows = deliveries()
        assert len(rows) == 1 and rows[0]["status"] == "PENDING" and rows[0]["attempts"] == 0, rows
        compose("restart", "api")
        eventually(lambda: http("/health/ready", token=None)[0] == 200,
                   "API did not recover after restart", seconds=120)
        status, raw = http("/v1/events/" + event)
        assert status == 200 and json.loads(raw)["id"] == event, (status, raw)
        status, raw = http("/v1/events", "POST", body, key)
        assert status == 200 and json.loads(raw)["event"]["id"] == event, (status, raw)
        rows = deliveries()
        assert len(rows) == 1 and rows[0]["status"] == "PENDING", rows
    finally:
        compose("start", "kafka-worker")

    def delivered():
        rows = deliveries()
        return len(rows) == 1 and rows[0]["status"] == "DELIVERED" and rows[0]["attempts"] >= 1

    eventually(delivered, "Queued delivery did not recover", seconds=120)
    message = kafka("/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server", "kafka:9092",
                    "--topic", topic, "--from-beginning", "--max-messages", "1",
                    "--timeout-ms", "60000", timeout=75)
    envelope = json.loads(message.strip())
    assert envelope["id"] == event and envelope["payload"] == body["payload"], envelope
    print("PASS: queued delivery survives worker outage and API restart; broker message and acknowledgement verified")


if __name__ == "__main__":
    concurrent_idempotency()
    outage_and_recovery()
