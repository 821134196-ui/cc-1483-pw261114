"""Cluster inventory: scan disk blocks partition by partition, in batches.

The scanner is the only component that pretends to talk to storage nodes.  It
reports what it *found*, never what it expects to find, and it is explicit
about every partition that did not answer completely.  A partition the
scanner could not fully account for is not proof of anything, which is the
whole point of the two reclaim policies implemented in ``worker``.
"""

from __future__ import annotations

import hashlib
import json

from . import db, core


class InventoryResult:
    def __init__(self, run_id: int, status: str, partitions: dict):
        self.run_id = run_id
        self.status = status
        self.partitions = partitions


def run_inventory(
    db_path,
    *,
    unreachable: set[int] | None = None,
    partial: set[int] | None = None,
    omit_blocks: set[str] | None = None,
    batch_size: int = 4,
) -> InventoryResult:
    """Scan every node and persist one inventory run.

    ``unreachable`` partitions lose all batches (node down).
    ``partial`` partitions lose their tail batches (node flaky / timed out).
    ``omit_blocks`` are blocks that the node fails to list even though it
    answered every batch; these simulate silent on-disk loss.
    """
    unreachable = unreachable or set()
    partial = partial or set()
    omit_blocks = omit_blocks or set()
    conn = db.connect(db_path)
    try:
        now = core.now_ts()
        if omit_blocks:
            # Simulated silent disk loss: the copy is gone on the node while
            # the index still says present.  Record it as an index mutation
            # *before* the run snapshots index_seq, so this scan started
            # after the loss and may legitimately prove the block gone.
            with db.write_tx(conn):
                for b in sorted(omit_blocks):
                    conn.execute(
                        "UPDATE blocks SET status = 'reclaimed', "
                        "reclaimed_at = ? WHERE block_id = ? AND "
                        "status = 'present'", (now, b))
                db.add_event(conn, now, "disk_loss", None, json.dumps(
                    {"blocks": sorted(omit_blocks)}))
                db.bump_seq(conn)
        seq = db.current_seq(conn)
        with db.write_tx(conn):
            conn.execute(
                "INSERT INTO inventory_runs (started_at, index_seq, status) "
                "VALUES (?, ?, 'running')", (now, seq)
            )
            run_id = conn.execute(
                "SELECT last_insert_rowid() AS id"
            ).fetchone()["id"]
            db.add_event(conn, now, "inventory_start", None, json.dumps({
                "run_id": run_id, "index_seq": seq,
                "unreachable": sorted(unreachable),
                "partial": sorted(partial),
                "batch_size": batch_size,
            }))

        parts = conn.execute(
            "SELECT partition, node FROM topology ORDER BY partition"
        ).fetchall()
        partition_states: dict[int, str] = {}

        for p in parts:
            partition, node = p["partition"], p["node"]
            blocks = [
                r["block_id"] for r in conn.execute(
                    "SELECT block_id FROM blocks WHERE partition = ? "
                    "AND status = 'present' ORDER BY block_id", (partition,)
                )
            ]
            batches = [blocks[i:i + batch_size]
                       for i in range(0, len(blocks), batch_size)]
            # A partition with zero blocks still needs one empty batch to
            # attest "the node answered and there is nothing there".
            expected = max(1, len(batches))
            received = 0
            if partition in unreachable:
                with db.write_tx(conn):
                    conn.execute(
                        "INSERT INTO inventory_batches (run_id, partition, node, "
                        "batch_no, state, block_count, error) "
                        "VALUES (?, ?, ?, 0, 'missing', 0, ?)",
                        (run_id, partition, node, 'node unreachable')
                    )
                    conn.execute(
                        "INSERT INTO inventory_partitions (run_id, partition, "
                        "node, state, expected_batches, received_batches, error) "
                        "VALUES (?, ?, ?, 'unreachable', ?, 0, ?)",
                        (run_id, partition, node, expected, "node unreachable")
                    )
                partition_states[partition] = "unreachable"
                continue

            # Flaky nodes return only their first two-thirds of batches,
            # always losing at least one (otherwise "partial" would not mean
            # partial for a single-block partition).
            stop_at = expected
            flaky_error = None
            if partition in partial:
                stop_at = max(0, min(expected - 1, (expected * 2) // 3))
                flaky_error = "connection reset after batch cutoff"
            delivered = batches[:stop_at]
            if expected == 1 and not batches and partition not in partial:
                # Empty partition, fully read: one empty batch attests it.
                delivered = [[]]
            with db.write_tx(conn):
                for i, chunk in enumerate(delivered):
                    digest = hashlib.sha256(
                        "\n".join(chunk).encode()
                    ).hexdigest()
                    conn.execute(
                        "INSERT INTO inventory_batches (run_id, partition, "
                        "node, batch_no, state, block_count, digest, "
                        "received_at) VALUES (?, ?, ?, ?, 'received', ?, ?, ?)",
                        (run_id, partition, node, i, len(chunk), digest, now),
                    )
                    for bid in chunk:
                        conn.execute(
                            "INSERT OR IGNORE INTO inventory_blocks (run_id, "
                            "block_id, partition, node, batch_no) "
                            "VALUES (?, ?, ?, ?, ?)",
                            (run_id, bid, partition, node, i),
                        )
                    received += 1
                if stop_at < expected:
                    for batch_no in range(stop_at, expected):
                        conn.execute(
                            "INSERT INTO inventory_batches (run_id, partition, "
                            "node, batch_no, state, block_count, error) "
                            "VALUES (?, ?, ?, ?, 'missing', 0, ?)",
                            (run_id, partition, node, batch_no, flaky_error),
                        )
                state = "complete" if stop_at >= expected else "partial"
                conn.execute(
                    "INSERT INTO inventory_partitions (run_id, partition, "
                    "node, state, expected_batches, received_batches, error) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (run_id, partition, node, state, expected, received,
                     flaky_error),
                )
            partition_states[partition] = state

        overall = "complete"
        if any(s == "unreachable" for s in partition_states.values()):
            overall = "incomplete"
        elif any(s == "partial" for s in partition_states.values()):
            overall = "incomplete"
        with db.write_tx(conn):
            conn.execute(
                "UPDATE inventory_runs SET finished_at = ?, status = ? "
                "WHERE run_id = ?", (core.now_ts(), overall, run_id)
            )
            db.add_event(conn, core.now_ts(), "inventory_finish", None,
                         json.dumps({"run_id": run_id, "status": overall,
                                     "partitions": partition_states}))
        return InventoryResult(run_id, overall, partition_states)
    finally:
        conn.close()


def partition_proof(conn, run_id: int, partition: int,
                   min_index_seq: int = 0) -> str:
    """Did this partition answer *all* of its batches in this run?

    ``min_index_seq`` additionally requires the scan to postdate the index
    mutation that created the block it is asked about.  A scan that started
    before the block existed has batch coverage yet cannot prove anything
    about that block, so it reports ``predates_block``.
    """
    row = conn.execute(
        "SELECT state, expected_batches, received_batches, index_seq FROM "
        "inventory_partitions JOIN inventory_runs USING (run_id) "
        "WHERE run_id = ? AND partition = ?",
        (run_id, partition),
    ).fetchone()
    if row is None:
        return "not_scanned"
    if row["state"] != "complete":
        return row["state"]
    if row["received_batches"] < row["expected_batches"]:
        return "partial"
    if min_index_seq > int(row["index_seq"]):
        return "predates_block"
    return "complete"
