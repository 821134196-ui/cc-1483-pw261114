"""End-to-end replay: the same numbered steps the guide uses.

Run ``python3 -m tests.replay`` or point the guide's shell block at it.
Each step prints what happened and the per-block ledger, so the transcript is
reproducible.

The scenario:
  1. object ``alpha`` written twice (two versions, shared blocks)
  2. object ``beta`` written, then overwritten by an in-flight upload
  3. ``alpha`` soft-deleted; op 1 is pending
  4. worker claims op 1 then is SIGKILLed  -> op stays "claimed"
  5. restore ``alpha``                     -> op revoked, old object back
  6. second delete; inventory with node n1 unreachable and node n2 flaky
  7. partition mode frees only what proven partitions allow
  8. full mode refuses the incomplete run but accepts a complete one
"""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def cli(*args, allow_fail=True):
    cmd = [sys.executable, "-m", "objstore", *args]
    out = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True)
    try:
        data = json.loads(out.stdout)
    except json.JSONDecodeError:
        print(out.stdout, out.stderr)
        raise
    return data


def show(title, data, keys=None):
    print(f"\n## {title}")
    if keys:
        data = {k: data.get(k) for k in keys}
    print(json.dumps(data, indent=2, sort_keys=True))


def explain(conn, key):
    rows = conn.execute(
        "SELECT b.block_id, b.partition, b.node, b.status, b.created_seq, "
        "d.action, d.reason "
        "FROM blocks b LEFT JOIN decisions d ON d.block_id = b.block_id "
        "JOIN version_blocks vb ON vb.block_id = b.block_id "
        "JOIN versions v ON v.version_id = vb.version_id "
        "WHERE v.key = ? ORDER BY b.block_id, d.decision_id", (key,)
    ).fetchall()
    out = {}
    for r in rows:
        out[r[0]] = {"partition": r[1], "node": r[2], "status": r[3],
                     "created_seq": r[4], "decision": r[5],
                     "reason": r[6]}
    return out


def main():
    d = tempfile.mkdtemp(prefix="objstore-replay-")
    dbp = os.path.join(d, "replay.db")
    p = lambda *a: cli(*a, "--db", dbp)

    cli("init", "--db", dbp, "--partitions", "3", "--chunk-size", "8")
    a1 = p("put", "--key", "alpha", "--size", "32")
    a2 = p("put", "--key", "alpha", "--size", "32")
    print("alpha v1 blocks", a1["blocks"])
    print("alpha v2 blocks", a2["blocks"])

    b1 = p("put", "--key", "beta", "--size", "16")
    up = p("upload-begin", "--key", "beta", "--total-blocks", "2")
    p("upload-block", "--upload-id", str(up["upload_id"]), "--index", "0",
      "--payload", "first-half")
    p("upload-block", "--upload-id", str(up["upload_id"]), "--index", "1",
      "--payload", "second-half")
    print("beta v1 blocks", b1["blocks"])

    op = p("delete", "--key", "alpha", "--grace", "PT0S")
    print("delete ->", op)

    scan0 = p("scan", "--batch-size", "2")
    crash = subprocess.run(
        [sys.executable, "-m", "objstore", "reclaim", "--db", dbp,
         "--mode", "full", "--inventory-run", str(scan0["run_id"]),
         "--crash-after-claim"], cwd=ROOT, capture_output=True, text=True,
    )
    print("worker killed with exit", crash.returncode)

    conn = sqlite3.connect(dbp)
    state = conn.execute(
        "SELECT state, claimed_by FROM deletion_ops WHERE op_id = ?",
        (op["op_id"],)).fetchone()
    print("op state after crash:", state)
    conn.close()

    rest = p("restore", "--key", "alpha")
    print("restore ->", rest)

    op2 = p("delete", "--key", "alpha", "--grace", "PT0S")
    print("delete again ->", op2)
    scan_bad = p("scan", "--batch-size", "2", "--unreachable", "1",
                 "--partial", "2")
    print("scan (n1 down, n2 flaky) ->", scan_bad)
    full_bad = p("reclaim", "--mode", "full",
                 "--inventory-run", str(scan_bad["run_id"]))
    print("full mode on incomplete run ->", full_bad.get("error"))
    part = p("reclaim", "--mode", "partition", "--no-sweep",
             "--inventory-run", str(scan_bad["run_id"]))
    show("partition reclaim on incomplete run", part,
         ["claimed", "deferred", "blocks_reclaimed", "blocks_retained"])

    scan_ok = p("scan", "--batch-size", "2")
    full_ok = p("reclaim", "--mode", "full",
                "--inventory-run", str(scan_ok["run_id"]))
    show("full reclaim on complete run", full_ok,
         ["claimed", "deferred", "blocks_reclaimed", "blocks_retained",
          "orphans_reclaimed", "orphans_retained"])

    ab = p("upload-abort", "--upload-id", str(up["upload_id"]))
    print("\nabort in-flight beta upload ->", ab)
    sweep = p("reclaim", "--mode", "full",
              "--inventory-run", str(scan_ok["run_id"]), "--claim-limit", "0")
    show("orphan sweep after abort", sweep, ["orphans_reclaimed",
                                             "orphans_retained"])

    conn = sqlite3.connect(dbp)
    print("\n## per-block ledger")
    for key in ("alpha", "beta"):
        print(key, json.dumps(explain(conn, key), indent=2, sort_keys=True))
    print("\nblock states:", dict(conn.execute(
        "SELECT status, COUNT(*) FROM blocks GROUP BY status").fetchall()))
    conn.close()
    print("\nartifacts:", dbp)


if __name__ == "__main__":
    main()
