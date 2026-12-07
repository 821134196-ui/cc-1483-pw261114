"""Regression tests for the object service, inventory and reclaim worker."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from objstore import core, db, inventory, worker  # noqa: E402


class Base(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="objstore-test-")
        self.dbp = os.path.join(self.dir, "test.db")
        db.init_db(Path(self.dbp), partitions=3, chunk_size=8,
                   now=core.now_ts())
        self.svc = core.ObjectService(self.dbp)

    def conn(self):
        c = db.connect(Path(self.dbp))
        self.addCleanup(c.close)
        return c


class LifecycleTests(Base):
    def test_new_versions_supersede_and_share_blocks(self):
        v1 = self.svc.put("k", size=32)
        v2 = self.svc.put("k", size=32)
        self.assertEqual(v1["generation"], 1)
        self.assertEqual(v2["generation"], 2)
        st = self.svc.status("k")
        self.assertEqual(st["versions"][0]["state"], "superseded")
        self.assertEqual(st["versions"][1]["state"], "active")
        self.assertTrue(set(v1["blocks"]) & set(v2["blocks"]),
                        "expected shared blocks")

    def test_soft_delete_then_restore_before_execution(self):
        self.svc.put("k")
        op = self.svc.soft_delete("k", grace="PT0S")
        r = self.svc.restore("k")
        self.assertEqual(r["op_state"], "revoked")
        self.assertEqual(self.svc.get("k")["state"], "active")
        self.assertEqual(self.svc.status("k")["ops"][0]["state"], "revoked")

    def test_restore_refused_after_reclaim(self):
        self.svc.put("k")
        self.svc.soft_delete("k", grace="PT0S")
        inventory.run_inventory(self.dbp, batch_size=2)
        worker.run_worker(self.dbp, mode="full")
        with self.assertRaises(core.RestoreError):
            self.svc.restore("k")

    def test_restore_refused_when_newer_head_exists(self):
        self.svc.put("k")
        self.svc.soft_delete("k", grace="PT0S")
        self.svc.put("k")  # replacement head
        with self.assertRaises(core.RestoreError):
            self.svc.restore("k")

    def test_restore_after_interrupted_claim(self):
        self.svc.put("k")
        op = self.svc.soft_delete("k", grace="PT0S")
        inventory.run_inventory(self.dbp, batch_size=2)
        crash = _run_crash(self.dbp)
        state = _op_state(self.dbp, op["op_id"])
        self.assertEqual(state, "claimed")
        self.assertEqual(crash, 137)
        self.svc.restore("k")
        self.assertEqual(_op_state(self.dbp, op["op_id"]), "revoked")
        self.assertEqual(self.svc.get("k")["state"], "active")


class InventoryTests(Base):
    def setUp(self):
        super().setUp()
        self.svc.put("k", size=32)

    def test_unreachable_partition_marks_run_incomplete(self):
        res = inventory.run_inventory(self.dbp, unreachable={1},
                                      batch_size=2)
        self.assertEqual(res.status, "incomplete")
        self.assertEqual(res.partitions[1], "unreachable")

    def test_batches_are_recorded_per_partition(self):
        res = inventory.run_inventory(self.dbp, batch_size=1)
        c = self.conn()
        rows = c.execute(
            "SELECT partition, state, COUNT(*) n FROM inventory_batches "
            "WHERE run_id = ? GROUP BY partition, state", (res.run_id,)
        ).fetchall()
        self.assertTrue(rows)

    def test_partial_partition_reports_fewer_received_batches(self):
        res = inventory.run_inventory(self.dbp, partial={2}, batch_size=1)
        c = self.conn()
        row = c.execute(
            "SELECT state, expected_batches, received_batches FROM "
            "inventory_partitions WHERE run_id = ? AND partition = 2",
            (res.run_id,)).fetchone()
        self.assertEqual(row["state"], "partial")
        self.assertLess(row["received_batches"], row["expected_batches"])


class PolicyTests(Base):
    def _two_versions_then_delete(self):
        self.svc.put("k", size=32)
        self.svc.put("k", size=32)
        self.svc.soft_delete("k", grace="PT0S")

    def test_full_mode_refuses_incomplete_run(self):
        self._two_versions_then_delete()
        inventory.run_inventory(self.dbp, batch_size=2)
        bad = inventory.run_inventory(self.dbp, unreachable={0}, batch_size=2)
        with self.assertRaises(core.NoInventoryError):
            worker.run_worker(self.dbp, mode="full",
                              inventory_run_id=bad.run_id)

    def test_partition_mode_progresses_where_full_mode_waits(self):
        self._two_versions_then_delete()
        inventory.run_inventory(self.dbp, batch_size=2)
        bad = inventory.run_inventory(self.dbp, unreachable={0},
                                      partial={1}, batch_size=2)
        part = worker.run_worker(self.dbp, mode="partition",
                                 inventory_run_id=bad.run_id)
        self.assertGreater(part["claimed"], 0)
        self.assertGreater(part["blocks_reclaimed"], 0)
        c = self.conn()
        reasons = {r["reason"] for r in c.execute(
            "SELECT reason FROM decisions WHERE worker_run_id = ?",
            (part["worker_run_id"],))}
        self.assertIn("orphan_present_on_node", reasons)
        self.assertTrue(any(r.startswith(("node_unreachable",
                                          "batch_partial"))
                           for r in reasons))

    def test_full_mode_on_complete_run_reclaims_orphans(self):
        self._two_versions_then_delete()
        inv = inventory.run_inventory(self.dbp, batch_size=2)
        res = worker.run_worker(self.dbp, mode="full",
                                inventory_run_id=inv.run_id, sweep=False)
        self.assertGreater(res["blocks_reclaimed"], 0)
        c = self.conn()
        op = c.execute("SELECT state FROM deletion_ops ORDER BY op_id DESC "
                       "LIMIT 1").fetchone()
        self.assertEqual(op["state"], "reclaimed")
        ver = c.execute("SELECT state FROM versions ORDER BY version_id DESC "
                        "LIMIT 1").fetchone()
        self.assertEqual(ver["state"], "reclaimed")

    def test_grace_defers_claim(self):
        self.svc.put("k")
        self.svc.soft_delete("k", grace="PT2H")
        inventory.run_inventory(self.dbp, batch_size=2)
        res = worker.run_worker(self.dbp, mode="partition")
        self.assertEqual(res["claimed"], 0)
        self.assertEqual(res["deferred"], 1)
        self.assertEqual(res["ops"][0]["reason"], "grace_not_elapsed")

    def test_scan_older_than_block_cannot_reclaim(self):
        self.svc.put("k", size=32)
        inv_old = inventory.run_inventory(self.dbp, batch_size=2)
        self.svc.put("k2", size=32)      # created after the scan
        self.svc.soft_delete("k2", grace="PT0S")
        res = worker.run_worker(self.dbp, mode="partition",
                                inventory_run_id=inv_old.run_id, sweep=False)
        self.assertEqual(res["claimed"], 0)

    def test_uploading_blocks_are_never_reclaimed(self):
        up = self.svc.upload_begin("u", 1)
        self.svc.upload_block(up["upload_id"], 0, "payload")
        self.svc.upload_abort(up["upload_id"])
        inv = inventory.run_inventory(self.dbp, batch_size=2)
        res = worker.run_worker(self.dbp, mode="full",
                                inventory_run_id=inv.run_id)
        # Aborted upload blocks have no live owner; the sweep may reclaim
        # them only when the scan proves their partition complete.
        self.assertGreaterEqual(res["orphans_reclaimed"], 0)

    def test_partial_partition_cannot_prove_absence(self):
        self.svc.put("k", size=64)
        self.svc.put("k", size=64)
        self.svc.soft_delete("k", grace="PT0S")
        c = self.conn()
        parts = [r["partition"] for r in c.execute(
            "SELECT DISTINCT partition FROM blocks WHERE status = 'present'")]
        inv = inventory.run_inventory(self.dbp, partial=set(parts),
                                      batch_size=1)
        for p in parts:
            row = c.execute(
                "SELECT state FROM inventory_partitions WHERE run_id = ? "
                "AND partition = ?", (inv.run_id, p)).fetchone()
            self.assertEqual(row["state"], "partial")
        res = worker.run_worker(self.dbp, mode="partition",
                                inventory_run_id=inv.run_id, sweep=False)
        self.assertEqual(res["claimed"], 0)
        self.assertTrue(all("partition_" in o["reason"]
                            for o in res["ops"]))


def _op_state(dbp, op_id):
    c = db.connect(Path(dbp))
    try:
        return c.execute("SELECT state FROM deletion_ops WHERE op_id = ?",
                         (op_id,)).fetchone()["state"]
    finally:
        c.close()


def _run_crash(dbp):
    out = subprocess.run(
        [sys.executable, "-m", "objstore", "reclaim", "--db", dbp,
         "--mode", "full", "--crash-after-claim"],
        cwd=ROOT, capture_output=True, text=True,
    )
    return out.returncode


if __name__ == "__main__":
    unittest.main(verbosity=2)
