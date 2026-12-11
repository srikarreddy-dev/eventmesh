"""Dependency-free inventory of a clean, checked-out Git revision."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import stat
import subprocess
import sys

MAX_FILES = 20000
MAX_FILE = 64 * 1024 * 1024
MAX_TOTAL = 256 * 1024 * 1024
MAX_MANIFEST = 8 * 1024 * 1024


def git(root, *args):
    return subprocess.run(["git", "-C", str(root), *args], check=True,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                          timeout=30).stdout


def inventory(root):
    root = Path(root).resolve()
    if Path(os.fsdecode(git(root, "rev-parse", "--show-toplevel").rstrip(b"\n"))).resolve() != root:
        raise ValueError("root must be the repository root")
    revision = git(root, "rev-parse", "HEAD").decode().strip()
    if git(root, "status", "--porcelain", "-uno"):
        raise ValueError("tracked worktree is dirty")
    records = git(root, "ls-tree", "-r", "-z", "HEAD").split(b"\0")
    files = []
    total = 0
    for record in records:
        if not record:
            continue
        header, raw_path = record.split(b"\t", 1)
        mode, kind, oid = header.decode().split()
        if kind != "blob" or mode not in ("100644", "100755"):
            raise ValueError("unsupported tracked file type")
        relative = raw_path.decode("utf-8")
        path = root / relative
        if path.resolve() != path or not stat.S_ISREG(path.lstat().st_mode):
            raise ValueError("unsafe tracked path")
        size = path.stat().st_size
        if len(files) >= MAX_FILES or size > MAX_FILE or total + size > MAX_TOTAL:
            raise ValueError("inventory resource limit")
        digest = hashlib.sha256()
        read = 0
        with path.open("rb") as stream:
            while chunk := stream.read(65536):
                read += len(chunk)
                if read > size:
                    raise ValueError("tracked file changed")
                digest.update(chunk)
        if read != size:
            raise ValueError("tracked file changed")
        total += size
        files.append({"path": relative, "mode": mode, "size": size,
                      "git_blob": oid, "sha256": digest.hexdigest()})
    if git(root, "status", "--porcelain", "-uno") or git(root, "rev-parse", "HEAD").decode().strip() != revision:
        raise ValueError("revision changed during inventory")
    return {"schema_version": 1, "revision": revision, "files": sorted(files, key=lambda x: x["path"])}


def encode(report):
    return json.dumps(report, sort_keys=True, separators=(",", ":"), allow_nan=False).encode() + b"\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", default=".")
    parser.add_argument("--verify", type=Path)
    args = parser.parse_args()
    try:
        raw = encode(inventory(args.root))
        if len(raw) > MAX_MANIFEST:
            raise ValueError("manifest size limit")
        if args.verify:
            with args.verify.open("rb") as stream:
                expected = stream.read(MAX_MANIFEST + 1)
            if expected != raw:
                raise ValueError("inventory mismatch")
            print("Inventory verified")
        else:
            sys.stdout.buffer.write(raw)
        return 0
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        print(f"Inventory failed: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
