"""Exercise the local stack using an actual Kafka broker; disposable databases only."""
import json
from pathlib import Path
import subprocess
import time
from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError
import uuid

ROOT = Path(__file__).resolve().parents[1]
ENV = dict(line.split("=", 1) for line in (ROOT / ".env").read_text().splitlines()
           if line and not line.startswith("#") and "=" in line)
BASE = "http://127.0.0.1:8080"
TOKEN = ENV["EVENTMESH_API_TOKEN"]


def http(path, method="GET", body=None, key=None, token=TOKEN):
    headers = {}
    if token is not None:
        headers["Authorization"] = "Bearer " + token
    if key is not None:
        headers["Idempotency-Key"] = key
    data = None if body is None else json.dumps(body).encode()
    if data is not None:
        headers["Content-Type"] = "application/json"
    try:
        with urlopen(Request(BASE + path, data=data, headers=headers, method=method), timeout=10) as r:
            return r.status, r.read().decode()
    except HTTPError as e:
        return e.code, e.read().decode()


def kafka(*args, timeout=45):
    return subprocess.run(["docker", "compose", "exec", "-T", "kafka", *args],
                          cwd=ROOT, capture_output=True, text=True, timeout=timeout, check=True).stdout


def eventually(fn, description, seconds=75):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            if fn():
                return
        except (URLError, TimeoutError, ConnectionError):
            # A restarting service can reset a connection before HTTP headers arrive.
            pass
        time.sleep(2)
    raise AssertionError(description)


def main():
    assert http("/health/ready", token=None)[0] == 200
    assert http("/v1/events", token=None)[0] == 401
    run = uuid.uuid4().hex
    topic = "smoke-" + run
    kafka("/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:9092",
          "--create", "--topic", topic, "--partitions", "1", "--replication-factor", "1")
    status, raw = http("/v1/kafka-targets", "POST", {"topic": topic, "eventType": topic})
    assert status == 201, (status, raw)
    target = json.loads(raw)["id"]
    body = {"eventType": topic, "payload": "compose-smoke"}
    status, raw = http("/v1/events", "POST", body, run)
    assert status == 201, (status, raw)
    event = json.loads(raw)["event"]["id"]
    status, raw = http("/v1/events", "POST", body, run)
    assert status == 200 and json.loads(raw)["event"]["id"] == event
    message = kafka("/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server", "kafka:9092",
                    "--topic", topic, "--from-beginning", "--max-messages", "1", "--timeout-ms", "60000",
                    timeout=75)
    envelope = json.loads(message.strip())
    assert envelope["id"] == event and envelope["payload"] == "compose-smoke", envelope

    def delivered():
        status, raw = http("/v1/kafka-targets/" + target + "/deliveries")
        return status == 200 and any(row["eventId"] == event and row["status"] == "DELIVERED"
                                     for row in json.loads(raw))

    eventually(delivered, "Kafka acknowledgement was not recorded")
    assert http("/actuator/prometheus", token=None)[0] == 401
    status, raw = http("/actuator/prometheus")
    assert status == 200 and "eventmesh_delivery_backlog" in raw

    def scraped():
        with urlopen("http://127.0.0.1:9090/api/v1/query?query=up%7Bjob%3D%22eventmesh%22%7D", timeout=5) as r:
            result = json.load(r)["data"]["result"]
        return any(row["value"][1] == "1" for row in result)

    eventually(scraped, "Prometheus did not successfully scrape the API")
    with urlopen("http://127.0.0.1:3000/api/health", timeout=10) as r:
        assert json.load(r)["database"] == "ok"
    print("PASS: HTTP auth, publish, deduplication, real Kafka consume, persisted acknowledgement, Prometheus scrape and Grafana health")


if __name__ == "__main__":
    main()
