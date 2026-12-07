"""Command-line surface used by the replay guide and by the tests.

Every command prints one JSON document to stdout and exits non-zero only for
unexpected crashes; expected refusals (grace, missing inventory, restore of a
reclaimed version) are JSON with ``"ok": false`` and a machine-readable
``error``.  Paths are arguments, never inferred from the script's location.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from . import db, core, inventory as inv, worker, audit


def _emit(obj, ok=True):
    if isinstance(obj, dict) and "ok" not in obj:
        obj = {"ok": ok, **obj}
    print(json.dumps(obj, indent=2, sort_keys=True))


def cmd_init(args):
    now = args.now or core.now_ts()
    db.init_db(Path(args.db), args.partitions, args.chunk_size, now)
    _emit({"db": args.db, "partitions": args.partitions,
           "chunk_size": args.chunk_size, "created_at": now})


def cmd_put(args):
    svc = core.ObjectService(args.db)
    _emit(svc.put(args.key, size=args.size))


def cmd_get(args):
    svc = core.ObjectService(args.db)
    _emit(svc.get(args.key))


def cmd_delete(args):
    svc = core.ObjectService(args.db)
    try:
        _emit(svc.soft_delete(args.key, grace=args.grace,
                              request_id=args.request_id))
    except core.StoreError as exc:
        _emit({"error": type(exc).__name__, "message": str(exc)},
              ok=False)


def cmd_restore(args):
    svc = core.ObjectService(args.db)
    try:
        _emit(svc.restore(args.key))
    except core.StoreError as exc:
        _emit({"error": type(exc).__name__, "message": str(exc)},
              ok=False)


def cmd_status(args):
    svc = core.ObjectService(args.db)
    _emit(svc.status(args.key))


def cmd_upload_begin(args):
    svc = core.ObjectService(args.db)
    _emit(svc.upload_begin(args.key, args.total_blocks))


def cmd_upload_block(args):
    svc = core.ObjectService(args.db)
    _emit(svc.upload_block(args.upload_id, args.index, args.payload))


def cmd_upload_commit(args):
    svc = core.ObjectService(args.db)
    try:
        _emit(svc.upload_commit(args.upload_id))
    except core.StoreError as exc:
        _emit({"error": type(exc).__name__, "message": str(exc)}, ok=False)


def cmd_upload_abort(args):
    svc = core.ObjectService(args.db)
    try:
        _emit(svc.upload_abort(args.upload_id))
    except core.StoreError as exc:
        _emit({"error": type(exc).__name__, "message": str(exc)}, ok=False)


def cmd_scan(args):
    res = inv.run_inventory(
        args.db,
        unreachable=set(args.unreachable or []),
        partial=set(args.partial or []),
        omit_blocks=set(args.omit_blocks or []),
        batch_size=args.batch_size,
    )
    _emit({"run_id": res.run_id, "status": res.status,
           "partitions": {str(k): v for k, v in res.partitions.items()}})


def cmd_reclaim(args):
    try:
        res = worker.run_worker(
            args.db, mode=args.mode, inventory_run_id=args.inventory_run,
            claim_limit=args.claim_limit, now=args.now,
            crash_after_claim=args.crash_after_claim,
            sweep=not args.no_sweep,
        )
    except core.StoreError as exc:
        _emit({"error": type(exc).__name__, "message": str(exc)}, ok=False)
        return
    _emit(res)


def cmd_audit(args):
    _emit(audit.collect(args.db))


def cmd_explain(args):
    _emit(audit.explain(args.db, args.key))


def cmd_events(args):
    conn = db.connect(Path(args.db))
    try:
        rows = conn.execute(
            "SELECT at, kind, subject, detail FROM events ORDER BY event_id"
        ).fetchall()
        print(json.dumps([dict(r) for r in rows], indent=2))
    finally:
        conn.close()


def build_parser():
    p = argparse.ArgumentParser(prog="objstore")
    sub = p.add_subparsers(dest="cmd", required=True)

    def common(sp):
        sp.add_argument("--db", required=True)
        return sp

    sp = common(sub.add_parser("init"))
    sp.add_argument("--partitions", type=int, default=6)
    sp.add_argument("--chunk-size", type=int, default=16)
    sp.add_argument("--now")

    sp = common(sub.add_parser("put"))
    sp.add_argument("--key", required=True)
    sp.add_argument("--size", type=int, default=64)

    sp = common(sub.add_parser("get"))
    sp.add_argument("--key", required=True)

    sp = common(sub.add_parser("delete"))
    sp.add_argument("--key", required=True)
    sp.add_argument("--grace", default="PT1H")
    sp.add_argument("--request-id")

    sp = common(sub.add_parser("restore"))
    sp.add_argument("--key", required=True)

    sp = common(sub.add_parser("status"))
    sp.add_argument("--key", required=True)

    sp = common(sub.add_parser("upload-begin"))
    sp.add_argument("--key", required=True)
    sp.add_argument("--total-blocks", type=int, default=2)

    sp = common(sub.add_parser("upload-block"))
    sp.add_argument("--upload-id", type=int, required=True)
    sp.add_argument("--index", type=int, required=True)
    sp.add_argument("--payload", required=True)

    sp = common(sub.add_parser("upload-commit"))
    sp.add_argument("--upload-id", type=int, required=True)

    sp = common(sub.add_parser("upload-abort"))
    sp.add_argument("--upload-id", type=int, required=True)

    sp = common(sub.add_parser("scan"))
    sp.add_argument("--unreachable", type=int, nargs="*", default=[])
    sp.add_argument("--partial", type=int, nargs="*", default=[])
    sp.add_argument("--omit-blocks", nargs="*", default=[])
    sp.add_argument("--batch-size", type=int, default=4)

    sp = common(sub.add_parser("reclaim"))
    sp.add_argument("--mode", choices=["full", "partition"], required=True)
    sp.add_argument("--inventory-run", type=int, default=None)
    sp.add_argument("--claim-limit", type=int, default=10)
    sp.add_argument("--now", default=None)
    sp.add_argument("--crash-after-claim", action="store_true",
                    help="simulate SIGKILL right after the durable claim")
    sp.add_argument("--no-sweep", action="store_true",
                    help="skip the unowned-orphan sweep for this pass")

    common(sub.add_parser("audit"))
    sp = common(sub.add_parser("explain"))
    sp.add_argument("--key", required=True)
    common(sub.add_parser("events"))
    return p


def main(argv=None):
    args = build_parser().parse_args(argv)
    handler = {
        "init": cmd_init,
        "put": cmd_put,
        "get": cmd_get,
        "delete": cmd_delete,
        "restore": cmd_restore,
        "status": cmd_status,
        "upload-begin": cmd_upload_begin,
        "upload-block": cmd_upload_block,
        "upload-commit": cmd_upload_commit,
        "upload-abort": cmd_upload_abort,
        "scan": cmd_scan,
        "reclaim": cmd_reclaim,
        "audit": cmd_audit,
        "explain": cmd_explain,
        "events": cmd_events,
    }[args.cmd]
    return handler(args)


if __name__ == "__main__":
    sys.exit(main())
