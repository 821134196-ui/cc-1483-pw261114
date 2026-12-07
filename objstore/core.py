"""Core object service: versions, uploads, tombstones and reclaim queue."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

from . import db


class StoreError(Exception):
    """Generic, expected failure of an operation."""


class ConflictError(StoreError):
    pass


class RestoreError(StoreError):
    pass


class NoInventoryError(StoreError):
    pass


def to_ts(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_time(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def now_ts() -> str:
    return to_ts(datetime.now(timezone.utc))


def _bump(conn: sqlite3.Connection) -> int:
    return db.bump_seq(conn)


def _event(conn: sqlite3.Connection, kind: str, subject: str | None,
           detail: dict | str) -> None:
    text = detail if isinstance(detail, str) else json.dumps(
        detail, sort_keys=True, ensure_ascii=False
    )
    db.add_event(conn, now_ts(), kind, subject, text)


class ObjectService:
    """Logical object index plus the chunk-level block store it points at.

    Blocks live on nodes, partitioned by content hash.  The service owns the
    authoritative index (SQLite) and never reads nodes directly; inventory and
    the reclaim worker do that through the same connection.
    """

    def __init__(self, db_path: str | Path):
        self.db_path = Path(db_path)
        if not self.db_path.exists():
            raise StoreError(f"database {self.db_path} does not exist")

    # -- plumbing ---------------------------------------------------------
    def _conn(self) -> sqlite3.Connection:
        return db.connect(self.db_path)

    # -- object lifecycle -------------------------------------------------
    def put(self, key: str, size: int = 64) -> dict:
        """Create a new active version; the previous active one is superseded.

        The new version is immediately active (local writes are not exposed via
        an uploading session), letting subsequent versions share blocks with
        their predecessors.  Returning the manifest makes the stored data
        inspectable without a node round-trip.
        """
        now = now_ts()
        with self._open() as conn:
            with db.write_tx(conn):
                # The version's creation sequence must be assigned before
                # any block can claim created_seq; bump once, here, so blocks
                # inherit a sequence the inventory's index_seq can compare.
                _bump(conn)
                created_seq = db.current_seq(conn)
                gen_row = conn.execute(
                    "SELECT COALESCE(MAX(generation), 0) AS g FROM versions "
                    "WHERE key = ?", (key,)
                ).fetchone()
                generation = int(gen_row["g"]) + 1
                conn.execute(
                    "INSERT INTO versions (key, generation, state, created_at) "
                    "VALUES (?, ?, 'active', ?)",
                    (key, generation, now),
                )
                vid = conn.execute(
                    "SELECT last_insert_rowid() AS id"
                ).fetchone()["id"]
                old = conn.execute(
                    "SELECT version_id, generation FROM versions "
                    "WHERE key = ? AND state = 'active' AND version_id <> ?",
                    (key, vid),
                ).fetchall()
                for row in old:
                    conn.execute(
                        "UPDATE versions SET state = 'superseded' "
                        "WHERE version_id = ?", (row["version_id"],)
                    )
                conn.execute(
                    "UPDATE versions SET committed_at = ? WHERE version_id = ?",
                    (now, vid),
                )
                conn.execute(
                    "INSERT INTO objects (key, active_version_id, created_at, "
                    "updated_at) VALUES (?, ?, ?, ?) "
                    "ON CONFLICT(key) DO UPDATE SET "
                    "active_version_id = excluded.active_version_id, "
                    "updated_at = excluded.updated_at",
                    (key, vid, now, now),
                )
                blocks = self._write_blocks(
                    conn, vid, share_from=[r["version_id"] for r in old]
                    if old else [], size=size, created_seq=created_seq
                )
                # A new head makes the newest superseded generation the
                # rollback target; older ones can no longer be restored by
                # any code path, so retire them.  Retiring is index-only:
                # shared blocks stay because a live version owns them, and
                # blocks only this version held are left for the sweep.
                conn.execute(
                    "UPDATE versions SET state = 'retired', reclaimed_at = ? "
                    "WHERE key = ? AND state = 'superseded' AND version_id NOT "
                    "IN (SELECT version_id FROM versions WHERE key = ? AND "
                    "state = 'superseded' ORDER BY version_id DESC LIMIT 1)",
                    (now, key, key),
                )
                _bump(conn)
                _event(conn, "put", key, {
                    "version_id": vid, "generation": generation,
                    "size": size, "blocks": len(blocks),
                    "superseded": [r["version_id"] for r in old],
                })
                return {"version_id": vid, "generation": generation,
                        "state": "active", "blocks": blocks}

    def _write_blocks(self, conn, version_id: int, share_from: list[int],
                      size: int, created_seq: int) -> list[str]:
        """Attach blocks to a version, sharing blocks of prior versions.

        Sharing is content-keyed: an identical block id created for an older
        version of the same key is reused rather than written twice.
        """
        prior = []
        for old_vid in share_from:
            prior.extend(
                r["block_id"] for r in conn.execute(
                    "SELECT block_id FROM version_blocks WHERE version_id = ? "
                    "ORDER BY ordinal", (old_vid,)
                )
            )
        parts = int(db.get_config(conn, "partitions"))
        chunk = int(db.get_config(conn, "chunk_size"))
        # Deterministic pseudo-chunking for a 64-byte payload: most blocks are
        # shared with the prior version, a few differ, which exercises the
        # multi-owner retain path.
        payload = hashlib.sha256(f"v{version_id}:{size}".encode()).hexdigest()
        nblocks = max(1, (size + chunk - 1) // chunk)
        blocks: list[str] = []
        for i in range(nblocks):
            if i < len(prior) and (i % 3 != 0):
                bid = prior[i]
                if self._block_alive(conn, bid):
                    blocks.append(bid)
                    continue
            bid = hashlib.sha256(
                f"blk:{version_id}:{i}:{payload[:8]}".encode()
            ).hexdigest()[:24]
            partition = int(bid, 16) % parts
            node = "n%d" % partition
            conn.execute(
                "INSERT INTO blocks (block_id, partition, node, size, status, "
                "created_seq, created_at) VALUES (?, ?, ?, ?, 'present', ?, ?)",
                (bid, partition, node, min(chunk, size - i * chunk),
                 created_seq, now_ts()),
            )
            blocks.append(bid)
        conn.execute("DELETE FROM version_blocks WHERE version_id = ?",
                     (version_id,))
        for ordinal, bid in enumerate(blocks):
            conn.execute(
                "INSERT INTO version_blocks (version_id, ordinal, block_id) "
                "VALUES (?, ?, ?)", (version_id, ordinal, bid)
            )
        return blocks

    @staticmethod
    def _block_alive(conn, block_id: str) -> bool:
        row = conn.execute(
            "SELECT status FROM blocks WHERE block_id = ?", (block_id,)
        ).fetchone()
        return row is not None and row["status"] == "present"

    def get(self, key: str) -> dict:
        with self._open() as conn:
            obj = conn.execute(
                "SELECT * FROM objects WHERE key = ?", (key,)
            ).fetchone()
            if obj is None:
                raise StoreError(f"no object {key}")
            vid = obj["active_version_id"]
            ver = conn.execute(
                "SELECT * FROM versions WHERE version_id = ?", (vid,)
            ).fetchone()
            blocks = [
                r["block_id"] for r in conn.execute(
                    "SELECT block_id FROM version_blocks WHERE version_id = ? "
                    "ORDER BY ordinal", (vid,))
            ]
            return {
                "key": key, "version_id": vid,
                "generation": ver["generation"], "state": ver["state"],
                "blocks": blocks, "block_states": [
                    conn.execute("SELECT status FROM blocks WHERE block_id = ?",
                                 (b,)).fetchone()["status"] for b in blocks],
                "block_reasons": [
                    self._block_reason(conn, b) for b in blocks],
            }

    @staticmethod
    def _block_reason(conn, block_id: str) -> str:
        owners = [r["key"] + "/g" + str(r["generation"]) + "/" + r["state"]
                  for r in conn.execute(
                      "SELECT v.key, v.generation, v.state FROM version_blocks "
                      "vb JOIN versions v USING (version_id) WHERE "
                      "vb.block_id = ? AND v.state IN ('active', 'superseded')",
                      (block_id,))]
        uploads = [f"{r['key']}#{r['upload_id']}" for r in conn.execute(
            "SELECT u.key, u.upload_id FROM upload_blocks ub JOIN uploads u "
            "USING (upload_id) WHERE ub.block_id = ? AND u.state = 'uploading'",
            (block_id,))]
        if owners or uploads:
            return "referenced: " + ", ".join(owners + uploads)
        return "unreferenced"
    def soft_delete(self, key: str, grace: str = "PT1H",
                    request_id: str | None = None) -> dict:
        """Tombstone the active version and queue a revocable reclaim op.

        The version leaves the active index immediately (reads stop seeing
        it), but its blocks are only candidates.  The decision between
        "wait for a complete inventory" and "reclaim per-partition once that
        partition is fully accounted for" is made downstream by the worker;
        this call only records the intent and the grace window.
        """
        now = now_ts()
        grace_until = _add_duration(now, grace)
        with self._open() as conn:
            with db.write_tx(conn):
                obj = conn.execute(
                    "SELECT * FROM objects WHERE key = ?", (key,)
                ).fetchone()
                if obj is None:
                    raise StoreError(f"no object {key}")
                vid = obj["active_version_id"]
                if vid is None:
                    pending = conn.execute(
                        "SELECT version_id, state FROM deletion_ops WHERE "
                        "key = ? AND state IN ('pending','claimed','partial') "
                        "ORDER BY op_id DESC LIMIT 1", (key,)).fetchone()
                    if pending:
                        raise ConflictError(
                            f"{key} already has an open deletion "
                            f"(op for version {pending['version_id']}, "
                            f"state={pending['state']}); restore it or let "
                            "the worker finish first")
                    raise StoreError(
                        f"{key} has no active version; nothing to delete")
                ver = conn.execute(
                    "SELECT * FROM versions WHERE version_id = ?", (vid,)
                ).fetchone()
                if ver["state"] != "active":
                    raise StoreError(
                        f"{key} is {ver['state']}, not active; nothing to delete"
                    )
                conn.execute(
                    "UPDATE versions SET state = 'soft_deleted', deleted_at = ? "
                    "WHERE version_id = ?", (now, vid)
                )
                conn.execute(
                    "UPDATE objects SET active_version_id = NULL "
                    "WHERE key = ?", (key,)
                )
                conn.execute(
                    "INSERT INTO deletion_ops (version_id, key, state, "
                    "requested_at, request_seq, grace_until) "
                    "VALUES (?, ?, 'pending', ?, ?, ?)",
                    (vid, key, now, db.current_seq(conn) + 1, grace_until),
                )
                op_id = conn.execute(
                    "SELECT last_insert_rowid() AS id"
                ).fetchone()["id"]
                _bump(conn)
                _event(conn, "soft_delete", key, {
                    "version_id": vid, "op_id": op_id, "grace": grace,
                    "grace_until": grace_until,
                    "request_id": request_id,
                })
                return {"key": key, "version_id": vid, "op_id": op_id,
                        "state": "pending", "grace_until": grace_until}

    def restore(self, key: str) -> dict:
        """Undo a deletion instruction that has not been executed yet.

        Legal only while the version is still soft_deleted.  Once a worker
        has reclaimed it the blocks may be gone; once any block is gone the
        version cannot be made readable again, so ``partial``/``reclaimed``
        ops are refused.
        """
        now = now_ts()
        with self._open() as conn:
            with db.write_tx(conn):
                obj = conn.execute(
                    "SELECT * FROM objects WHERE key = ?", (key,)
                ).fetchone()
                if obj is None:
                    raise RestoreError(f"no object {key}")
                if obj["active_version_id"] is not None:
                    cur = conn.execute(
                        "SELECT generation FROM versions WHERE version_id = ?",
                        (obj["active_version_id"],))
                    raise RestoreError(
                        f"{key} already has an active version "
                        f"(g{cur.fetchone()['generation']}); "
                        "restore would create a second head"
                    )
                rows = conn.execute(
                    "SELECT * FROM versions WHERE key = ? AND state = "
                    "'soft_deleted' ORDER BY version_id DESC LIMIT 1", (key,)
                ).fetchone()
                if rows is None:
                    raise RestoreError(
                        f"no soft-deleted version for {key}; nothing to restore"
                    )
                vid = rows["version_id"]
                op = conn.execute(
                    "SELECT * FROM deletion_ops WHERE version_id = ? AND "
                    "state IN ('pending', 'claimed', 'partial')", (vid,)
                ).fetchone()
                if op is None:
                    raise RestoreError(
                        f"version {vid} has no unexecuted deletion; "
                        f"state={rows['state']}"
                    )
                if op["state"] == "partial":
                    raise RestoreError(
                        f"deletion op {op['op_id']} already reclaimed some "
                        "blocks; restore would return a truncated object"
                    )
                conn.execute(
                    "UPDATE versions SET state = 'active', deleted_at = NULL "
                    "WHERE version_id = ?", (vid,)
                )
                conn.execute(
                    "UPDATE objects SET active_version_id = ? WHERE key = ?",
                    (vid, key)
                )
                conn.execute(
                    "UPDATE deletion_ops SET state = 'revoked', revoked_at = ? "
                    "WHERE op_id = ?", (now, op["op_id"])
                )
                # Every block of the restored version must still be present:
                # restore is refused once the op is partial/reclaimed, so
                # this is a defensive check, not a repair.  If any block was
                # freed by a sibling op, refuse rather than claim a block
                # back that no longer exists on disk.
                missing = [r["block_id"] for r in conn.execute(
                    "SELECT vb.block_id FROM version_blocks vb JOIN blocks b "
                    "USING (block_id) WHERE vb.version_id = ? AND "
                    "b.status = 'reclaimed'", (vid,))]
                if missing:
                    raise RestoreError(
                        f"version {vid} has {len(missing)} block(s) already "
                        "reclaimed; restore would return a truncated object")
                _bump(conn)
                _event(conn, "restore", key, {
                    "version_id": vid, "op_id": op["op_id"],
                    "op_previous_state": op["state"],
                })
                return {"key": key, "version_id": vid, "op_id": op["op_id"],
                        "op_state": "revoked"}

    def status(self, key: str) -> dict:
        with self._open() as conn:
            obj = conn.execute(
                "SELECT * FROM objects WHERE key = ?", (key,)
            ).fetchone()
            versions = conn.execute(
                "SELECT version_id, generation, state, created_at, deleted_at, "
                "reclaimed_at FROM versions WHERE key = ? "
                "ORDER BY version_id", (key,)
            ).fetchall()
            ops = conn.execute(
                "SELECT * FROM deletion_ops WHERE key = ? ORDER BY op_id",
                (key,)
            ).fetchall()
            ups = conn.execute(
                "SELECT * FROM uploads WHERE key = ? ORDER BY upload_id",
                (key,)
            ).fetchall()
            return {
                "key": key,
                "active_version_id":
                    obj["active_version_id"] if obj else None,
                "versions": [dict(v) for v in versions],
                "ops": [dict(o) for o in ops],
                "uploads": [dict(u) for u in ups],
            }

    # -- upload sessions ---------------------------------------------------
    def upload_begin(self, key: str, total_blocks: int) -> dict:
        now = now_ts()
        with self._open() as conn:
            with db.write_tx(conn):
                _bump(conn)
                conn.execute(
                    "INSERT INTO uploads (key, state, created_at, updated_at) "
                    "VALUES (?, 'uploading', ?, ?)", (key, now, now)
                )
                uid = conn.execute(
                    "SELECT last_insert_rowid() AS id"
                ).fetchone()["id"]
                _bump(conn)
                _event(conn, "upload_begin", key, {
                    "upload_id": uid, "total_blocks": total_blocks,
                })
                return {"upload_id": uid, "key": key,
                        "state": "uploading"}

    def upload_block(self, upload_id: int, index: int, payload: str) -> dict:
        """Accept one chunk of an in-flight upload.

        The block is marked ``present`` and owned by the upload session, so it
        stays live even if no committed version references it yet.  A worker
        must never touch blocks owned by an ``uploading`` session; that is one
        of the "why retained" reasons.
        """
        now = now_ts()
        with self._open() as conn:
            with db.write_tx(conn):
                up = conn.execute(
                    "SELECT * FROM uploads WHERE upload_id = ?", (upload_id,)
                ).fetchone()
                if up is None:
                    raise StoreError(f"no upload session {upload_id}")
                if up["state"] != "uploading":
                    raise ConflictError(
                        f"upload {upload_id} is {up['state']}, cannot accept"
                    )
                bid = hashlib.sha256(
                    f"up{upload_id}:{index}:{payload}".encode()
                ).hexdigest()[:24]
                parts = int(db.get_config(conn, "partitions"))
                partition = int(bid, 16) % parts
                _bump(conn)
                created_seq = db.current_seq(conn)
                conn.execute(
                    "INSERT INTO blocks (block_id, partition, node, size, "
                    "status, created_seq, created_at) "
                    "VALUES (?, ?, ?, ?, 'present', ?, ?) "
                    "ON CONFLICT(block_id) DO UPDATE SET status = 'present', "
                    "reclaimed_at = NULL",
                    (bid, partition, "n%d" % partition, len(payload),
                     created_seq, now),
                )
                conn.execute(
                    "INSERT OR REPLACE INTO upload_blocks "
                    "(upload_id, ordinal, block_id) VALUES (?, ?, ?)",
                    (upload_id, index, bid),
                )
                conn.execute("UPDATE uploads SET updated_at = ? "
                             "WHERE upload_id = ?", (now, upload_id))
                _bump(conn)
                _event(conn, "upload_block", up["key"], {
                    "upload_id": upload_id, "index": index, "block_id": bid,
                })
                return {"upload_id": upload_id, "index": index,
                        "block_id": bid, "partition": partition}

    def upload_commit(self, upload_id: int) -> dict:
        now = now_ts()
        with self._open() as conn:
            with db.write_tx(conn):
                up = conn.execute(
                    "SELECT * FROM uploads WHERE upload_id = ?", (upload_id,)
                ).fetchone()
                if up is None:
                    raise StoreError(f"no upload session {upload_id}")
                if up["state"] != "uploading":
                    raise ConflictError(f"upload {upload_id} is {up['state']}")
                obj = conn.execute(
                    "SELECT * FROM objects WHERE key = ?", (up["key"],)
                ).fetchone()
                if obj is not None and obj["active_version_id"] is not None:
                    raise ConflictError(
                        f"{up['key']} gained an active version while the "
                        "upload was open; refusing to publish over it"
                    )
                gen_row = conn.execute(
                    "SELECT COALESCE(MAX(generation), 0) AS g FROM versions "
                    "WHERE key = ?", (up["key"],)
                ).fetchone()
                generation = int(gen_row["g"]) + 1
                conn.execute(
                    "INSERT INTO versions (key, generation, state, created_at, "
                    "committed_at) VALUES (?, ?, 'active', ?, ?)",
                    (up["key"], generation, now, now),
                )
                vid = conn.execute(
                    "SELECT last_insert_rowid() AS id"
                ).fetchone()["id"]
                blocks = [
                    r["block_id"] for r in conn.execute(
                        "SELECT block_id FROM upload_blocks WHERE upload_id = ? "
                        "ORDER BY ordinal", (upload_id,)
                    )
                ]
                conn.execute(
                    "INSERT INTO version_blocks (version_id, ordinal, block_id) "
                    "SELECT ?, ordinal, block_id FROM upload_blocks "
                    "WHERE upload_id = ?", (vid, upload_id)
                )
                conn.execute(
                    "UPDATE uploads SET state = 'committed', updated_at = ?, "
                    "committed_version_id = ? WHERE upload_id = ?",
                    (now, vid, upload_id),
                )
                conn.execute(
                    "INSERT INTO objects (key, active_version_id, created_at, "
                    "updated_at) VALUES (?, ?, ?, ?) "
                    "ON CONFLICT(key) DO UPDATE SET "
                    "active_version_id = excluded.active_version_id, "
                    "updated_at = excluded.updated_at",
                    (up["key"], vid, now, now),
                )
                _bump(conn)
                _event(conn, "upload_commit", up["key"], {
                    "upload_id": upload_id, "version_id": vid,
                    "generation": generation, "blocks": len(blocks),
                })
                return {"upload_id": upload_id, "version_id": vid,
                        "key": up["key"], "generation": generation,
                        "blocks": blocks}

    def upload_abort(self, upload_id: int) -> dict:
        """Abort a session; its blocks become unowned candidates, not garbage.

        They are left ``present`` so a later inventory/worker pass can reclaim
        them once they are proven unreferenced — aborting is an index
        operation, not a storage operation.
        """
        now = now_ts()
        with self._open() as conn:
            with db.write_tx(conn):
                up = conn.execute(
                    "SELECT * FROM uploads WHERE upload_id = ?", (upload_id,)
                ).fetchone()
                if up is None:
                    raise StoreError(f"no upload session {upload_id}")
                if up["state"] != "uploading":
                    raise ConflictError(f"upload {upload_id} is {up['state']}")
                conn.execute(
                    "UPDATE uploads SET state = 'aborted', updated_at = ? "
                    "WHERE upload_id = ?", (now, upload_id)
                )
                n = conn.execute(
                    "SELECT COUNT(*) AS n FROM upload_blocks WHERE upload_id = ?",
                    (upload_id,)
                ).fetchone()["n"]
                _bump(conn)
                _event(conn, "upload_abort", up["key"], {
                    "upload_id": upload_id, "blocks_released": n,
                })
                return {"upload_id": upload_id, "state": "aborted",
                        "blocks_released": n}

    # -- context manager --------------------------------------------------
    def _open(self):
        service = self

        class _Ctx:
            def __enter__(self):
                self.conn = service._conn()
                return self.conn

            def __exit__(self, *exc):
                self.conn.close()
                return False

        return _Ctx()


# -- duration parsing ----------------------------------------------------
_UNITS = {"S": 1, "M": 60, "H": 3600, "D": 86400}


def _add_duration(ts: str, iso: str) -> str:
    if not (iso.startswith("PT") or iso.startswith("P")):
        raise ValueError(f"unsupported duration {iso!r}")
    body = iso[1:]
    sign = 1
    if body.startswith("-"):
        sign = -1
        body = body[1:]
    total = 0
    num = ""
    in_time = False
    for ch in body:
        if ch == "T":
            in_time = True
            continue
        if ch.isdigit():
            num += ch
            continue
        if ch not in "SMHD":
            raise ValueError(f"unsupported duration {iso!r}")
        if not num:
            raise ValueError(f"unsupported duration {iso!r}")
        if ch in "SMH" and not in_time:
            # ISO-8601 puts S/M/H after the T marker; be lenient anyway.
            pass
        total += int(num) * _UNITS[ch]
        num = ""
    if num:
        raise ValueError(f"dangling number in duration {iso!r}")
    dt = parse_time(ts) + _timedelta(sign * total)
    return to_ts(dt)


def _timedelta(seconds: int):
    from datetime import timedelta
    return timedelta(seconds=seconds)
