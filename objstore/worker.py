"""Reclaim worker: claims durable deletion ops and decides per block.

Two policies, both honest about what an inventory proves:

``full``
    Only an inventory run whose *every* partition is ``complete`` may be
    used.  One pass then judges all candidates against a single cluster-wide
    snapshot.  Highest confidence, but a single unreachable node stalls
    every reclaim, including on healthy partitions.

``partition``
    A candidate is judged against a run where *its own* partition is
    complete.  Healthy partitions are freed while a down node is still
    missing; garbage on the down node simply waits.  Each decision rests on
    that one node's batches and on the block having existed before the scan
    started (``created_seq <= index_seq``); a scan that predates a block
    cannot call it absent.

Batches are what the node returns.  A block absent from a *partial* batch
list is not absent from disk; only a ``complete`` partition yields absence.

Ownership is the index, not the disk: a block is retained while any of
these holds
  * an active version references it,
  * the newest superseded version references it (rollback target; older
    superseded generations are marked ``retired`` when a newer head appears),
  * a soft-deleted version references it whose deletion is *still revocable*,
  * an upload session in state ``uploading`` references it.
Anything else is garbage, whether or not it has a deletion op pointing at it;
that is why an aborted upload's blocks are swept by the same evidence rules.
"""

from __future__ import annotations

import json
import os

from . import core, db


def _owners(conn, block_id: str, exclude_version_id: int | None = None):
    """Every index owner that could keep the block alive.

    The version being reclaimed is excluded: its blocks are the candidates.
    A *different* soft-deleted version whose deletion is still revocable
    counts as an owner, because reclaiming a shared block under it would
    make that version impossible to restore.
    """
    owners = []
    sql = (
        "SELECT v.version_id, v.key, v.generation, v.state "
        "FROM version_blocks vb JOIN versions v USING (version_id) "
        "WHERE vb.block_id = ? AND v.state IN "
        "('active', 'superseded', 'soft_deleted')"
    )
    for r in conn.execute(sql, (block_id,)):
        if exclude_version_id is not None and \
                r["version_id"] == exclude_version_id:
            continue
        suffix = ""
        if r["state"] == "soft_deleted":
            op = conn.execute(
                "SELECT state FROM deletion_ops WHERE version_id = ? "
                "AND state IN ('pending', 'claimed', 'partial') "
                "ORDER BY op_id DESC LIMIT 1", (r["version_id"],)
            ).fetchone()
            if op is None:
                continue
            suffix = f"(revocable,op={op['state']})"
        owners.append(
            f"version:{r['key']}/g{r['generation']}/{r['state']}{suffix}"
        )
    for r in conn.execute(
        "SELECT u.upload_id, u.key, u.state FROM upload_blocks ub "
        "JOIN uploads u USING (upload_id) "
        "WHERE ub.block_id = ? AND u.state = 'uploading'",
        (block_id,),
    ):
        owners.append(f"upload:{r['key']}#{r['upload_id']}/{r['state']}")
    return owners


def _candidate_ops(conn):
    return conn.execute(
        "SELECT * FROM deletion_ops WHERE state IN "
        "('pending', 'claimed', 'partial') ORDER BY op_id"
    ).fetchall()


def run_worker(db_path, *, mode: str, inventory_run_id: int | None = None,
               claim_limit: int = 10, now: str | None = None,
               crash_after_claim: bool = False,
               sweep: bool = True) -> dict:
    """One worker pass.  Crash-safe: every claim is committed before I/O.

    A claim that is not executed (worker killed, or policy says "wait") leaves
    ``state='claimed'`` on disk.  Restore accepts a pending/claimed/partial
    op, so an old object comes back after an interrupted worker.  That is
    deliberate: the instruction is durable, the *execution* is not, and only
    execution is irreversible.
    """
    if mode not in ("full", "partition"):
        raise core.StoreError(f"unknown mode {mode!r}")
    conn = db.connect(db_path)
    now = now or core.now_ts()
    try:
        with db.write_tx(conn):
            conn.execute(
                "INSERT INTO worker_runs (mode, inventory_run_id, started_at, "
                "status) VALUES (?, ?, ?, 'running')",
                (mode, inventory_run_id, now),
            )
            worker_run_id = conn.execute(
                "SELECT last_insert_rowid() AS id"
            ).fetchone()["id"]
        db.add_event(conn, now, "worker_start", None, json.dumps({
            "worker_run_id": worker_run_id, "mode": mode,
            "inventory_run_id": inventory_run_id,
        }))

        if inventory_run_id is None:
            with db.write_tx(conn):
                row = conn.execute(
                    "SELECT run_id FROM inventory_runs "
                    "ORDER BY run_id DESC LIMIT 1").fetchone()
                if row is None:
                    raise core.NoInventoryError(
                        "no inventory has ever run; refusing to reclaim")
                inventory_run_id = int(row["run_id"])
                conn.execute(
                    "UPDATE worker_runs SET inventory_run_id = ? "
                    "WHERE worker_run_id = ?",
                    (inventory_run_id, worker_run_id))
        inv = conn.execute(
            "SELECT * FROM inventory_runs WHERE run_id = ?",
            (inventory_run_id,)).fetchone()
        if inv is None:
            raise core.StoreError(f"no inventory run {inventory_run_id}")
        if inv["status"] != "complete" and mode == "full":
            raise core.NoInventoryError(
                f"inventory run {inventory_run_id} is {inv['status']}; "
                "full mode needs every partition complete")

        stats = {"worker_run_id": worker_run_id,
                 "inventory_run_id": inventory_run_id,
                 "claimed": 0, "executed": 0, "deferred": 0,
                 "blocks_reclaimed": 0, "blocks_retained": 0,
                 "orphans_reclaimed": 0, "orphans_retained": 0, "ops": []}

        decided: set[str] = set()
        ops = _candidate_ops(conn)[:claim_limit]
        for op in ops:
            gate = _gate(conn, op, now, worker_run_id, mode, inventory_run_id,
                         inv)
            stats["ops"].append(gate)
            if gate["outcome"] != "claimed":
                if gate["outcome"] == "deferred":
                    stats["deferred"] += 1
                continue
            stats["claimed"] += 1
            if crash_after_claim:
                # Simulate SIGKILL between durable claim and any block work.
                # os._exit skips finally/rollback: state stays 'claimed'.
                db.add_event(conn, now, "worker_crash", op["key"], json.dumps({
                    "worker_run_id": worker_run_id, "op_id": op["op_id"],
                    "after": "claim",
                }))
                os._exit(137)
            r = _execute_claim(conn, op, now, worker_run_id, mode,
                               inventory_run_id, inv, decided)
            if r["outcome"] == "executed":
                stats["executed"] += 1
            stats["blocks_reclaimed"] += r["reclaimed"]
            stats["blocks_retained"] += r["retained"]

        if sweep:
            # Passes with claim_limit=0 are pure sweeps; that is how an
            # operator reports on orphans without claiming any op.
            s = _sweep(conn, now, worker_run_id, mode, inventory_run_id, inv,
                       decided)
            stats["orphans_reclaimed"] = s["reclaimed"]
            stats["orphans_retained"] = s["retained"]

        with db.write_tx(conn):
            conn.execute(
                "UPDATE worker_runs SET finished_at = ?, claimed = ?, "
                "executed = ?, deferred = ?, blocks_reclaimed = ?, "
                "blocks_retained = ?, orphans_reclaimed = ?, "
                "orphans_retained = ?, status = 'done' WHERE worker_run_id = ?",
                (core.now_ts(), stats["claimed"], stats["executed"],
                 stats["deferred"], stats["blocks_reclaimed"],
                 stats["blocks_retained"], stats["orphans_reclaimed"],
                 stats["orphans_retained"], worker_run_id))
            db.add_event(conn, core.now_ts(), "worker_finish", None,
                         json.dumps({"worker_run_id": worker_run_id,
                                     "mode": mode,
                                     "stats": {k: v for k, v in stats.items()
                                               if k != "ops"}}))
        return stats
    finally:
        conn.close()


def _gate(conn, op, now, worker_run_id, mode, inventory_run_id, inv):
    """Grace + policy check; commit state=claimed before touching blocks."""
    if op["grace_until"] > now:
        _skip(conn, op, now, worker_run_id,
              "grace_not_elapsed", {"grace_until": op["grace_until"],
                                    "now": now})
        return {"op_id": op["op_id"], "key": op["key"],
                "outcome": "deferred", "reason": "grace_not_elapsed",
                "grace_until": op["grace_until"]}

    if mode == "partition":
        reason = _partition_ready(conn, op, inventory_run_id)
        if reason:
            _skip(conn, op, now, worker_run_id, reason,
                  {"inventory_run_id": inventory_run_id})
            return {"op_id": op["op_id"], "key": op["key"],
                    "outcome": "deferred", "reason": reason}

    if int(op["request_seq"]) > int(inv["index_seq"]):
        _skip(conn, op, now, worker_run_id, "scan_predates_delete",
              {"inventory_run_id": inventory_run_id,
               "request_seq": op["request_seq"],
               "index_seq": inv["index_seq"]})
        return {"op_id": op["op_id"], "key": op["key"],
                "outcome": "deferred", "reason": "scan_predates_delete"}

    with db.write_tx(conn):
        cur = conn.execute(
            "SELECT state FROM deletion_ops WHERE op_id = ?",
            (op["op_id"],)).fetchone()
        if cur is None or cur["state"] not in ("pending", "claimed", "partial"):
            return {"op_id": op["op_id"], "key": op["key"],
                    "outcome": "gone",
                    "state": cur["state"] if cur else None}
        conn.execute(
            "UPDATE deletion_ops SET state = 'claimed', claimed_at = ?, "
            "claimed_by = ?, attempts = attempts + 1 WHERE op_id = ?",
            (now, f"worker-{worker_run_id}", op["op_id"]))
        db.add_event(conn, now, "op_claimed", op["key"], json.dumps({
            "op_id": op["op_id"], "previous_state": cur["state"],
            "worker_run_id": worker_run_id,
            "inventory_run_id": inventory_run_id,
        }))
    return {"op_id": op["op_id"], "key": op["key"], "outcome": "claimed",
            "previous_state": cur["state"]}


def _skip(conn, op, now, worker_run_id, reason, extra):
    db.add_event(conn, now, "worker_skip", op["key"], json.dumps({
        "op_id": op["op_id"], "worker_run_id": worker_run_id,
        "reason": reason, **extra,
    }, sort_keys=True))


def _partition_ready(conn, op, inventory_run_id: int):
    """Early-delete gate: at least one partition holding this version's
    blocks must be complete in this run.

    Deliberately not all-or-nothing: the partition policy's point is to free
    what is proven while the unproven parts wait.  Per-block judging in
    ``_judge`` then decides each candidate against its own partition.  If no
    relevant partition is proven, the whole op waits -- claiming it would
    produce no decision at all.
    """
    from . import inventory as inv_mod
    parts = [
        int(r["partition"]) for r in conn.execute(
            "SELECT DISTINCT b.partition FROM version_blocks vb "
            "JOIN blocks b USING (block_id) WHERE vb.version_id = ?",
            (op["version_id"],))
    ]
    if not parts:
        return "op_has_no_blocks"
    states = {p: inv_mod.partition_proof(conn, inventory_run_id, p,
                                         int(op["request_seq"]))
              for p in sorted(parts)}
    if any(s == "complete" for s in states.values()):
        return None
    priority = ("unreachable", "partial", "predates_block", "not_scanned")
    for candidate in priority:
        if candidate in states.values():
            return f"partition_{candidate}"
    return "partition_unproven"


def _execute_claim(conn, op, now, worker_run_id, mode, inventory_run_id,
                   inv, decided: set[str] | None = None):
    """Judge each block, then commit the whole outcome atomically.

    Decisions and index mutations commit together; a crash before commit
    leaves the op ``claimed`` and the blocks untouched, so a later pass
    (or a restore) can still resolve it.
    """
    if decided is None:
        decided = set()
    ver = conn.execute(
        "SELECT * FROM versions WHERE version_id = ?",
        (op["version_id"],)).fetchone()
    if ver is None:
        raise core.StoreError(f"op {op['op_id']} points at missing version")
    if ver["state"] in ("active", "reclaimed"):
        _finish_stale_op(conn, op, ver["state"], now)
        return {"outcome": "executed", "reclaimed": 0, "retained": 0,
                "remaining": 0}

    block_ids = [
        r["block_id"] for r in conn.execute(
            "SELECT block_id FROM version_blocks WHERE version_id = ? "
            "ORDER BY ordinal", (op["version_id"],))
    ]
    decisions = []
    reclaimed = retained = unresolved = 0
    for bid in block_ids:
        if bid in decided:
            continue
        block = conn.execute(
            "SELECT * FROM blocks WHERE block_id = ?", (bid,)).fetchone()
        if block is None:
            decisions.append((bid, None, "retained", "missing_index_entry",
                              "manifest entry has no blocks row", False))
            retained += 1
            unresolved += 1
            continue
        if block["status"] == "reclaimed":
            decisions.append((bid, block, "already_reclaimed",
                              "already_reclaimed",
                              f"reclaimed at {block['reclaimed_at']}", True))
            continue
        verdict = _judge(conn, block, op, inventory_run_id, inv, mode)
        action = "reclaimed" if verdict["action"] == "reclaim" else "retained"
        if action == "reclaimed":
            reclaimed += 1
        else:
            retained += 1
        if not verdict["settled"]:
            unresolved += 1
        decisions.append((bid, block, action, verdict["reason"],
                          verdict["detail"], verdict["settled"]))

    with db.write_tx(conn):
        # A restore may have raced us while decisions were being made.  Re-read
        # under the write lock; if the version is active again, no decision
        # below stands and no block may be marked free.
        cur = conn.execute(
            "SELECT state FROM versions WHERE version_id = ?",
            (op["version_id"],)).fetchone()
        if cur["state"] == "active":
            conn.execute(
                "UPDATE deletion_ops SET state = 'revoked', revoked_at = ? "
                "WHERE op_id = ?", (now, op["op_id"]))
            db.add_event(conn, now, "op_skipped", op["key"], json.dumps({
                "op_id": op["op_id"],
                "reason": "version_restored_during_execute"}))
            return {"outcome": "executed", "reclaimed": 0, "retained": 0,
                    "remaining": len(block_ids)}

        decided.update(bid for bid, *_rest in decisions)
        for bid, block, action, reason, detail, _settled in decisions:
            conn.execute(
                "INSERT INTO decisions (worker_run_id, block_id, partition, "
                "node, action, reason, detail, decided_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (worker_run_id, bid, block["partition"] if block else -1,
                 block["node"] if block else "?", action, reason, detail,
                 now))
            if action == "reclaimed":
                conn.execute(
                    "UPDATE blocks SET status = 'reclaimed', reclaimed_at = ? "
                    "WHERE block_id = ?", (now, bid))

        if unresolved == 0:
            conn.execute(
                "UPDATE versions SET state = 'reclaimed', reclaimed_at = ? "
                "WHERE version_id = ?", (now, op["version_id"]))
            conn.execute(
                "UPDATE deletion_ops SET state = 'reclaimed', "
                "reclaimed_at = ?, claimed_at = NULL, claimed_by = NULL, "
                "last_error = NULL WHERE op_id = ?", (now, op["op_id"]))
        elif reclaimed:
            conn.execute(
                "UPDATE deletion_ops SET state = 'partial', claimed_at = NULL, "
                "claimed_by = NULL, last_error = ? WHERE op_id = ?",
                (f"{unresolved} block(s) await proven partitions",
                 op["op_id"]))
        else:
            conn.execute(
                "UPDATE deletion_ops SET state = 'pending', claimed_at = NULL, "
                "claimed_by = NULL, last_error = ? WHERE op_id = ?",
                ("nothing settled; all blocks retained", op["op_id"]))
        db.add_event(conn, now, "op_executed", op["key"], json.dumps({
            "op_id": op["op_id"], "worker_run_id": worker_run_id,
            "mode": mode, "inventory_run_id": inventory_run_id,
            "blocks": len(block_ids), "reclaimed": reclaimed,
            "retained": retained, "unresolved": unresolved,
        }, sort_keys=True))
    return {"outcome": "executed", "reclaimed": reclaimed,
            "retained": retained, "remaining": unresolved}


def _sweep(conn, now, worker_run_id, mode, inventory_run_id, inv,
           decided: set[str]) -> dict:
    """Judge present blocks that no op visits (aborted uploads, lost owners).

    A block that was judged as *retained* by this pass is in ``decided`` and
    is skipped: the sweep must not silently upgrade a deferral into a
    reclaim.  Only blocks no op even looked at are considered here.
    """
    rows = conn.execute(
        "SELECT * FROM blocks WHERE status = 'present' ORDER BY block_id"
    ).fetchall()
    reclaimed = retained = 0
    batch = []
    for block in rows:
        if block["block_id"] in decided:
            continue
        if _owners(conn, block["block_id"]):
            continue
        verdict = _judge_noop(conn, block, inventory_run_id, inv, mode)
        action = "reclaimed" if verdict["action"] == "reclaim" else "retained"
        if action == "reclaimed":
            reclaimed += 1
        else:
            retained += 1
        batch.append((block, action, verdict["reason"], verdict["detail"]))
    if not batch:
        return {"reclaimed": 0, "retained": retained}
    with db.write_tx(conn):
        # Recheck per block under the write lock: an upload may have adopted
        # one between the scan above and this commit.
        for block, action, reason, detail in batch:
            if action == "reclaimed" and _owners(conn, block["block_id"]):
                action, reason, detail = ("retained", "referenced",
                                          "acquired an owner during sweep")
            conn.execute(
                "INSERT INTO decisions (worker_run_id, block_id, partition, "
                "node, action, reason, detail, decided_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (worker_run_id, block["block_id"], block["partition"],
                 block["node"], action, reason, detail, now))
            if action == "reclaimed":
                conn.execute(
                    "UPDATE blocks SET status = 'reclaimed', reclaimed_at = ? "
                    "WHERE block_id = ?", (now, block["block_id"]))
        db.add_event(conn, now, "orphan_sweep", None, json.dumps({
            "worker_run_id": worker_run_id, "mode": mode,
            "inventory_run_id": inventory_run_id,
            "reclaimed": reclaimed, "retained": retained,
        }, sort_keys=True))
    return {"reclaimed": reclaimed, "retained": retained}


def _judge_noop(conn, block, inventory_run_id, inv, mode):
    """_judge without an op: only the scan/predates evidence applies."""
    from . import inventory as inv_mod
    partition = int(block["partition"])
    state = inv_mod.partition_proof(conn, inventory_run_id, partition,
                                    int(block["created_seq"]))
    if state != "complete":
        reason = ("node_unreachable" if state == "unreachable"
                  else "batch_partial" if state == "partial"
                  else "scan_predates_block" if state == "predates_block"
                  else "partition_not_scanned")
        return {"action": "retain", "reason": reason,
                "detail": f"run {inventory_run_id} partition {partition} "
                          f"state={state}; absence is not proven"}
    return _judge(conn, block, None, inventory_run_id, inv, mode)


def _finish_stale_op(conn, op, version_state, now):
    """Op whose version is already active/reclaimed: release it, don't redo."""
    with db.write_tx(conn):
        if version_state == "active":
            conn.execute(
                "UPDATE deletion_ops SET state = 'revoked', revoked_at = ? "
                "WHERE op_id = ?", (now, op["op_id"]))
        else:
            conn.execute(
                "UPDATE deletion_ops SET state = 'reclaimed', "
                "reclaimed_at = ?, claimed_at = NULL, claimed_by = NULL, "
                "last_error = NULL WHERE op_id = ?", (now, op["op_id"]))
    db.add_event(conn, now, "op_skipped", op["key"], json.dumps({
        "op_id": op["op_id"], "reason": f"version_{version_state}"}))


def _judge(conn, block, op, inventory_run_id, inv, mode):
    """Return action/reason/detail/settled for one candidate block."""
    owners = _owners(conn, block["block_id"],
                     op["version_id"] if op else None)
    if owners:
        return {"action": "retain", "reason": "referenced", "settled": True,
                "detail": "still owned by " + "; ".join(owners)}

    from . import inventory as inv_mod
    partition = int(block["partition"])
    state = inv_mod.partition_proof(conn, inventory_run_id, partition,
                                    int(block["created_seq"]))
    if state != "complete":
        reason = ("node_unreachable" if state == "unreachable"
                  else "batch_partial" if state == "partial"
                  else "scan_predates_block" if state == "predates_block"
                  else "partition_not_scanned")
        return {"action": "retain", "reason": reason, "settled": False,
                "detail": f"run {inventory_run_id} partition {partition} "
                          f"state={state}; absence is not proven"}

    seen = conn.execute(
        "SELECT batch_no FROM inventory_blocks WHERE run_id = ? "
        "AND block_id = ?", (inventory_run_id, block["block_id"]),
    ).fetchone()
    if seen:
        return {"action": "reclaim", "reason": "orphan_present_on_node",
                "settled": True,
                "detail": f"listed by complete partition {partition} in run "
                          f"{inventory_run_id} batch {seen['batch_no']}; "
                          "no live owner, so the copy is garbage"}
    return {"action": "reclaim", "reason": "absent_from_complete_scan",
            "settled": True,
            "detail": f"complete partition {partition} in run "
                      f"{inventory_run_id} did not list the block; the "
                      "physical copy is already gone, index row is stale"}


def _batch_counts(conn, run_id, partition):
    rows = conn.execute(
        "SELECT state, COUNT(*) AS n FROM inventory_batches "
        "WHERE run_id = ? AND partition = ? GROUP BY state",
        (run_id, partition)).fetchall()
    got = sum(r["n"] for r in rows if r["state"] == "received")
    missing = sum(r["n"] for r in rows if r["state"] == "missing")
    return f"received={got} missing={missing}"
