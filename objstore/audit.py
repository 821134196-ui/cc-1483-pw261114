"""Read-only reporting: the per-block ledger behind every reclaim decision.

``collect`` summarises the whole run; ``explain`` answers one key with a
ranked, human-readable reason for every block that was kept or freed.
"""

from __future__ import annotations

from . import db

REASON_TEXT = {
    "referenced": "a live version, in-flight upload or revocable deletion "
                  "still owns it",
    "inventory_incomplete": "full-mode policy: at least one partition never "
                            "finished, so absence anywhere is unproven",
    "node_unreachable": "the owning node did not answer at all; garbage on it "
                        "simply waits",
    "batch_partial": "the node answered only part of its batches; an unseen "
                     "block may be in the missing tail",
    "partition_not_scanned": "no inventory of this partition in the chosen run",
    "scan_predates_block": "the block was created after the scan began, so the "
                           "scan could not have listed it",
    "orphan_present_on_node": "a complete scan listed it, no live owner "
                              "explains it: the copy is garbage",
    "absent_from_complete_scan": "a complete scan did not list it and no live "
                                 "owner explains it: it is already gone and "
                                 "the index row is stale",
    "already_reclaimed": "freed by an earlier worker pass",
    "missing_index_entry": "manifest points at a block with no index row; "
                           "left alone rather than guessed at",
    "grace_not_elapsed": "deletion is still revocable during grace; nothing "
                         "was claimed",
    "not_yet_judged": "no worker pass has judged this block yet",
}


def collect(db_path) -> dict:
    conn = db.connect(db_path)
    try:
        runs = [dict(r) for r in conn.execute(
            "SELECT * FROM worker_runs ORDER BY worker_run_id")]
        invs = [dict(r) for r in conn.execute(
            "SELECT * FROM inventory_runs ORDER BY run_id")]
        parts = [dict(r) for r in conn.execute(
            "SELECT * FROM inventory_partitions ORDER BY run_id, partition")]
        batches = [dict(r) for r in conn.execute(
            "SELECT * FROM inventory_batches ORDER BY run_id, partition, "
            "batch_no")]
        ops = [dict(r) for r in conn.execute(
            "SELECT * FROM deletion_ops ORDER BY op_id")]
        by_reason = {
            r["reason"]: r["n"] for r in conn.execute(
                "SELECT reason, COUNT(*) AS n FROM decisions GROUP BY reason"
            )
        }
        by_action = {
            r["action"]: r["n"] for r in conn.execute(
                "SELECT action, COUNT(*) AS n FROM decisions GROUP BY action"
            )
        }
        block_status = {
            r["status"]: r["n"] for r in conn.execute(
                "SELECT status, COUNT(*) AS n FROM blocks GROUP BY status"
            )
        }
        return {
            "inventories": invs,
            "inventory_partitions": parts,
            "inventory_batches": batches,
            "worker_runs": runs,
            "deletion_ops": ops,
            "block_status": block_status,
            "decisions_by_action": by_action,
            "decisions_by_reason": by_reason,
            "reasons": {k: REASON_TEXT.get(k, "") for k in by_reason},
        }
    finally:
        conn.close()


def explain(db_path, key: str) -> dict:
    conn = db.connect(db_path)
    try:
        versions = [dict(r) for r in conn.execute(
            "SELECT * FROM versions WHERE key = ? ORDER BY version_id",
            (key,))]
        ops = [dict(r) for r in conn.execute(
            "SELECT * FROM deletion_ops WHERE key = ? ORDER BY op_id",
            (key,))]
        uploads = [dict(r) for r in conn.execute(
            "SELECT * FROM uploads WHERE key = ? ORDER BY upload_id", (key,))]
        seen: set[str] = set()
        ledger = []

        # Blocks contributed by committed versions, deduplicated across the
        # generations that share them.
        for b in conn.execute(
            "SELECT b.* FROM blocks b JOIN version_blocks vb USING (block_id) "
            "JOIN versions v USING (version_id) WHERE v.key = ? "
            "GROUP BY b.block_id ORDER BY b.block_id", (key,)).fetchall():
            seen.add(b["block_id"])
            ledger.append(_entry(conn, b["block_id"], b))

        # Blocks contributed by upload sessions (committed or not): a block
        # left behind by an aborted upload still belongs to this key's story.
        for b in conn.execute(
            "SELECT DISTINCT b.* FROM blocks b "
            "JOIN upload_blocks ub USING (block_id) "
            "JOIN uploads u USING (upload_id) WHERE u.key = ? "
            "ORDER BY b.block_id", (key,)).fetchall():
            if b["block_id"] in seen:
                continue
            ledger.append(_entry(conn, b["block_id"], b))

        return {"key": key, "versions": versions, "deletion_ops": ops,
                "uploads": uploads, "blocks": ledger}
    finally:
        conn.close()


def _current_owner(conn, block_id: str) -> str:
    owners = [
        f"version:{r['key']}/g{r['generation']}/{r['state']}"
        for r in conn.execute(
            "SELECT v.key, v.generation, v.state FROM version_blocks vb "
            "JOIN versions v USING (version_id) WHERE vb.block_id = ? "
            "AND v.state IN ('active', 'superseded', 'soft_deleted')",
            (block_id,))]
    owners += [
        f"upload:{r['key']}#{r['upload_id']}"
        for r in conn.execute(
            "SELECT u.key, u.upload_id FROM upload_blocks ub JOIN uploads u "
            "USING (upload_id) WHERE ub.block_id = ? AND u.state = 'uploading'",
            (block_id,))]
    return "; ".join(owners)


def _entry(conn, block_id: str, block) -> dict:
    history = [dict(r) for r in conn.execute(
        "SELECT worker_run_id, action, reason, detail FROM decisions "
        "WHERE block_id = ? ORDER BY decision_id", (block_id,))]
    last = history[-1] if history else None
    present = block["status"] == "present" if block is not None else False
    reason = last["reason"] if last else "not_yet_judged"
    detail = last["detail"] if last else ""
    if last is None:
        owners = _current_owner(conn, block_id)
        if owners:
            reason, detail = "referenced", "still owned by " + owners
        elif present:
            reason, detail = ("not_yet_judged",
                              "no worker pass has judged this block yet")
    return {
        "block_id": block_id,
        "partition": block["partition"] if block is not None else None,
        "node": block["node"] if block is not None else None,
        "status": block["status"] if block is not None else "no_index_row",
        "present": present,
        "decision": last["action"] if last else "pending",
        "reason": reason,
        "reason_text": REASON_TEXT.get(reason, ""),
        "detail": detail,
        "history": history,
    }
