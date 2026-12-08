"""Generate local-only credentials and start the Compose stack (Python 3.9+)."""
import argparse
import base64
import os
from pathlib import Path
import secrets
import subprocess

ROOT = Path(__file__).resolve().parents[1]
ENV = ROOT / ".env"
PRIVATE = ROOT / ".eventmesh-local"


def prepare():
    if not ENV.exists():
        values = {
            "EVENTMESH_DB_PASSWORD": secrets.token_urlsafe(32),
            "EVENTMESH_API_TOKEN": secrets.token_urlsafe(32),
            "EVENTMESH_WEBHOOK_ENCRYPTION_KEY": base64.b64encode(secrets.token_bytes(32)).decode("ascii"),
            "EVENTMESH_GRAFANA_PASSWORD": secrets.token_urlsafe(24),
        }
        fd = os.open(ENV, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as out:
            out.write("".join(k + "=" + v + "\n" for k, v in values.items()))
    values = dict(line.split("=", 1) for line in ENV.read_text(encoding="utf-8").splitlines()
                  if line and not line.startswith("#") and "=" in line)
    required = {"EVENTMESH_DB_PASSWORD", "EVENTMESH_API_TOKEN",
                "EVENTMESH_WEBHOOK_ENCRYPTION_KEY", "EVENTMESH_GRAFANA_PASSWORD"}
    if not all(values.get(k) for k in required):
        raise SystemExit("Existing .env is incomplete; preserve existing credentials and fix it manually.")
    PRIVATE.mkdir(mode=0o700, exist_ok=True)
    PRIVATE.chmod(0o700)
    token_path = PRIVATE / "prometheus-token"
    token_path.write_text(values["EVENTMESH_API_TOKEN"], encoding="utf-8")
    # The non-root Prometheus container must read this bind mount.
    # The containing directory is private on POSIX hosts.
    token_path.chmod(0o644)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["prepare", "up", "down", "status"], default="up", nargs="?")
    args = parser.parse_args()
    if args.action in ("prepare", "up"):
        prepare()
    commands = {
        "up": ["up", "-d", "--build", "--wait", "--wait-timeout", "240"],
        "down": ["down"],
        "status": ["ps"],
    }
    if args.action in commands:
        subprocess.run(["docker", "compose", *commands[args.action]], cwd=ROOT, check=True)
    if args.action == "up":
        print("API: http://127.0.0.1:8080/health/ready")
        print("Grafana: http://127.0.0.1:3000 (admin; password in .env)")
        print("Prometheus: http://127.0.0.1:9090")
        print("Local credentials are in .env; do not share or commit them.")


if __name__ == "__main__":
    main()
