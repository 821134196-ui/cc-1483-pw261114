"""SQLite schema and small transaction helpers."""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS config (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS meta (
    id            INTEGER PRIMARY KEY CHECK (id = 1),
    mutation_seq  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS topology (
    partition INTEGER PRIMARY KEY,
    node      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS objects (
    key               TEXT PRIMARY KEY,
    active_version_id INTEGER,
    created_at        TEXT NOT NULL,
    updated_at        TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS versions (
    version_id   INTEGER PRIMARY KEY AUTOINCREMENT,
    key          TEXT NOT NULL,
    generation   INTEGER NOT NULL,
    state        TEXT NOT NULL CHECK (state IN
                     ('active', 'superseded', 'soft_deleted', 'retired',
                      'reclaimed')),
    created_at   TEXT NOT NULL,
    committed_at TEXT,
    deleted_at   TEXT,
    reclaimed_at TEXT,
    UNIQUE (key, generation)
);
CREATE INDEX IF NOT EXISTS versions_key_state ON versions (key, state);

CREATE TABLE IF NOT EXISTS uploads (
    upload_id           INTEGER PRIMARY KEY AUTOINCREMENT,
    key                 TEXT NOT NULL,
    state               TEXT NOT NULL CHECK (state IN
                            ('uploading', 'committed', 'aborted')),
    created_at          TEXT NOT NULL,
    updated_at          TEXT NOT NULL,
    committed_version_id INTEGER
);

CREATE TABLE IF NOT EXISTS blocks (
    block_id     TEXT PRIMARY KEY,
    partition    INTEGER NOT NULL,
    node         TEXT NOT NULL,
    size         INTEGER NOT NULL,
    status       TEXT NOT NULL CHECK (status IN ('present', 'reclaimed')),
    created_seq  INTEGER NOT NULL,
    created_at   TEXT NOT NULL,
    reclaimed_at TEXT
);
CREATE INDEX IF NOT EXISTS blocks_partition ON blocks (partition);

CREATE TABLE IF NOT EXISTS version_blocks (
    version_id INTEGER NOT NULL,
    ordinal    INTEGER NOT NULL,
    block_id   TEXT NOT NULL,
    PRIMARY KEY (version_id, ordinal)
);
CREATE INDEX IF NOT EXISTS version_blocks_block ON version_blocks (block_id);

CREATE TABLE IF NOT EXISTS upload_blocks (
    upload_id INTEGER NOT NULL,
    ordinal   INTEGER NOT NULL,
    block_id  TEXT NOT NULL,
    PRIMARY KEY (upload_id, ordinal)
);
CREATE INDEX IF NOT EXISTS upload_blocks_block ON upload_blocks (block_id);

-- Block ownership is derived from the version and upload manifests below.
-- A block is live while at least one owning version is in state
-- active/superseded/soft_deleted, or one upload is still in state uploading.

-- Durable, revocable deletion instructions.  A row survives process crashes;
-- state=claimed means a worker has taken it but has not executed it yet.
CREATE TABLE IF NOT EXISTS deletion_ops (
    op_id         INTEGER PRIMARY KEY AUTOINCREMENT,
    version_id    INTEGER NOT NULL,
    key           TEXT NOT NULL,
    state         TEXT NOT NULL CHECK (state IN
                      ('pending', 'claimed', 'partial', 'reclaimed', 'revoked')),
    requested_at  TEXT NOT NULL,
    request_seq   INTEGER NOT NULL,
    grace_until   TEXT NOT NULL,
    claimed_at    TEXT,
    claimed_by    TEXT,
    attempts      INTEGER NOT NULL DEFAULT 0,
    reclaimed_at  TEXT,
    revoked_at    TEXT,
    last_error    TEXT
);
CREATE INDEX IF NOT EXISTS deletion_ops_version ON deletion_ops (version_id, op_id);
CREATE INDEX IF NOT EXISTS deletion_ops_state ON deletion_ops (state);
CREATE UNIQUE INDEX IF NOT EXISTS deletion_ops_one_open
    ON deletion_ops (version_id)
    WHERE state IN ('pending', 'claimed', 'partial');

CREATE TABLE IF NOT EXISTS inventory_runs (
    run_id       INTEGER PRIMARY KEY AUTOINCREMENT,
    started_at   TEXT NOT NULL,
    finished_at  TEXT,
    index_seq    INTEGER NOT NULL,
    status       TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS inventory_runs_started ON inventory_runs (started_at);

CREATE TABLE IF NOT EXISTS inventory_partitions (
    run_id            INTEGER NOT NULL,
    partition         INTEGER NOT NULL,
    node              TEXT NOT NULL,
    state             TEXT NOT NULL CHECK (state IN
                          ('complete', 'unreachable', 'partial')),
    expected_batches  INTEGER NOT NULL,
    received_batches  INTEGER NOT NULL,
    error             TEXT,
    PRIMARY KEY (run_id, partition)
);

-- One row per inventory batch that a node actually returned (or one row with
-- state=missing when the node could not be reached).  These rows are the
-- audit trail for "inventory comes back in batches".
CREATE TABLE IF NOT EXISTS inventory_batches (
    run_id      INTEGER NOT NULL,
    partition   INTEGER NOT NULL,
    node        TEXT NOT NULL,
    batch_no    INTEGER NOT NULL,
    state       TEXT NOT NULL CHECK (state IN ('received', 'missing')),
    block_count INTEGER NOT NULL,
    digest      TEXT,
    received_at TEXT,
    error       TEXT,
    PRIMARY KEY (run_id, partition, batch_no)
);

CREATE TABLE IF NOT EXISTS inventory_blocks (
    run_id    INTEGER NOT NULL,
    block_id  TEXT NOT NULL,
    partition INTEGER NOT NULL,
    node      TEXT NOT NULL,
    batch_no  INTEGER NOT NULL,
    PRIMARY KEY (run_id, block_id)
);
CREATE INDEX IF NOT EXISTS inventory_blocks_partition
    ON inventory_blocks (run_id, partition);

CREATE TABLE IF NOT EXISTS worker_runs (
    worker_run_id     INTEGER PRIMARY KEY AUTOINCREMENT,
    mode              TEXT NOT NULL CHECK (mode IN ('full', 'partition')),
    inventory_run_id  INTEGER,
    started_at        TEXT NOT NULL,
    finished_at       TEXT,
    claimed           INTEGER NOT NULL DEFAULT 0,
    executed          INTEGER NOT NULL DEFAULT 0,
    deferred          INTEGER NOT NULL DEFAULT 0,
    blocks_reclaimed  INTEGER NOT NULL DEFAULT 0,
    blocks_retained   INTEGER NOT NULL DEFAULT 0,
    orphans_reclaimed INTEGER NOT NULL DEFAULT 0,
    orphans_retained  INTEGER NOT NULL DEFAULT 0,
    status            TEXT NOT NULL,
    note              TEXT
);

-- One row per block considered by a worker/GC pass.  This is the per-block
-- answer to "why did this block stay or get reclaimed?".
CREATE TABLE IF NOT EXISTS decisions (
    decision_id  INTEGER PRIMARY KEY AUTOINCREMENT,
    worker_run_id INTEGER NOT NULL,
    block_id     TEXT NOT NULL,
    partition    INTEGER NOT NULL,
    node         TEXT NOT NULL,
    action       TEXT NOT NULL CHECK (action IN
                      ('reclaimed', 'retained', 'already_reclaimed',
                       'ref_released')),
    reason       TEXT NOT NULL,
    detail       TEXT NOT NULL,
    decided_at   TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS decisions_run ON decisions (worker_run_id);
CREATE INDEX IF NOT EXISTS decisions_block ON decisions (block_id);
CREATE UNIQUE INDEX IF NOT EXISTS decisions_run_block
    ON decisions (worker_run_id, block_id);

CREATE TABLE IF NOT EXISTS events (
    event_id  INTEGER PRIMARY KEY AUTOINCREMENT,
    at        TEXT NOT NULL,
    kind      TEXT NOT NULL,
    subject   TEXT,
    detail    TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS events_at ON events (at);
"""


def connect(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path), isolation_level=None, timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = OFF")
    return conn


@contextmanager
def write_tx(conn: sqlite3.Connection):
    """Serialised write transaction.

    ``BEGIN IMMEDIATE`` makes a restore racing a worker serialise correctly:
    either restore revokes the op before the worker sees it, or the worker
    marks it reclaimed first and the restore then fails.
    """
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield conn
    except BaseException:
        conn.execute("ROLLBACK")
        raise
    else:
        conn.execute("COMMIT")


def init_db(db_path: Path, partitions: int, chunk_size: int, now: str) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    conn = connect(db_path)
    try:
        conn.executescript(SCHEMA)
        with write_tx(conn):
            conn.execute(
                "INSERT OR REPLACE INTO config (key, value) VALUES (?, ?)",
                ("partitions", str(partitions)),
            )
            conn.execute(
                "INSERT OR REPLACE INTO config (key, value) VALUES (?, ?)",
                ("chunk_size", str(chunk_size)),
            )
            conn.execute(
                "INSERT OR REPLACE INTO config (key, value) VALUES (?, ?)",
                ("created_at", now),
            )
            conn.execute(
                "INSERT OR REPLACE INTO meta (id, mutation_seq) VALUES (1, 0)"
            )
            conn.execute("DELETE FROM topology")
            for p in range(partitions):
                conn.execute(
                    "INSERT INTO topology (partition, node) VALUES (?, ?)",
                    (p, f"n{p}"),
                )
    finally:
        conn.close()


def get_config(conn: sqlite3.Connection, key: str) -> str:
    row = conn.execute("SELECT value FROM config WHERE key = ?", (key,)).fetchone()
    if row is None:
        raise KeyError(f"missing config {key}")
    return row["value"]


def bump_seq(conn: sqlite3.Connection) -> int:
    conn.execute("UPDATE meta SET mutation_seq = mutation_seq + 1 WHERE id = 1")
    row = conn.execute("SELECT mutation_seq FROM meta WHERE id = 1").fetchone()
    return int(row["mutation_seq"])


def current_seq(conn: sqlite3.Connection) -> int:
    row = conn.execute("SELECT mutation_seq FROM meta WHERE id = 1").fetchone()
    return int(row["mutation_seq"])


def add_event(conn: sqlite3.Connection, at: str, kind: str,
              subject: str | None, detail: str) -> None:
    conn.execute(
        "INSERT INTO events (at, kind, subject, detail) VALUES (?, ?, ?, ?)",
        (at, kind, subject, detail),
    )
