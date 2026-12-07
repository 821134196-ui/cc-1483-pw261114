"""Replay the exact scenario the README walks through, with --now pinned.

The point of this script is reproducibility: a fixed `--now` for every worker
pass means the grace window and every decision are deterministic.  Run it and
compare the printed ledger with the README table; the block ids are stable for
the same partition count / chunk size / step order because they are content
hashes of the index sequence, not random ids.
"""

from __future__ import annotations

import json
import tempfile
import os
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def cli(dbp, *args):
    out = subprocess.run(
        [sys.executable, "-m", "objstore", *args],
        cwd=ROOT, capture_output=True, text=True,
    )
    if out.returncode != 0:
        print(out.stdout, out.stderr, file=sys.stderr)
    return json.loads(out.stdout)


def main():
    d = tempfile.mkdtemp(prefix="objstore-readme-")
    dbp = os.path.join(d, "demo.db")
    log = []

    def step(label, value):
        log.append((label, value))
        print(f"{label}: {json.dumps(value, sort_keys=True)}")

    step("init", cli(dbp, "init", "--db", dbp, "--partitions", "3",
                     "--chunk-size", "8"))
    step("put alpha v1", cli(dbp, "put", "--db", dbp, "--key", "alpha",
                             "--size", "32"))
    step("put alpha v2", cli(dbp, "put", "--db", dbp, "--key", "alpha",
                             "--size", "32"))
    step("delete alpha", cli(dbp, "delete", "--db", dbp, "--key", "alpha",
                             "--grace", "PT1H"))
    step("scan complete before grace", cli(dbp, "scan", "--db", dbp,
                                           "--batch-size", "2"))
    step("worker inside grace", cli(dbp, "reclaim", "--db", dbp,
                                    "--mode", "partition"))
    step("worker after grace", cli(
        dbp, "reclaim", "--db", dbp, "--mode", "partition",
        "--now", "2030-01-01T00:00:00Z",
    ))
    step("restore after reclaim", cli(dbp, "restore", "--db", dbp,
                                      "--key", "alpha"))
    step("audit", cli(dbp, "audit", "--db", dbp))
    step("explain alpha", cli(dbp, "explain", "--db", dbp, "--key", "alpha"))
    print("\ndb:", dbp)


if __name__ == "__main__":
    main()
