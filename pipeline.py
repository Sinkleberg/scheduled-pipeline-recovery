"""Reconcile daily exports with atomic window commits and a local operations outbox."""

import argparse
from contextlib import closing
from datetime import timedelta
import json
from pathlib import Path
import sqlite3

from source_controls import SourceIssue, digest, require_day, validate_drop

BUSY_EXIT = 75
HOLD_EXIT = 2
SCHEMA = """
CREATE TABLE settings (first_day TEXT NOT NULL);
CREATE TABLE settlement (
    event_id TEXT PRIMARY KEY, window TEXT NOT NULL, order_id TEXT NOT NULL,
    event_kind TEXT NOT NULL, net_cents INTEGER NOT NULL
);
CREATE INDEX settlement_window ON settlement(window);
CREATE TABLE completed (
    window TEXT PRIMARY KEY, source_sha256 TEXT NOT NULL, row_count INTEGER NOT NULL,
    sum_cents INTEGER NOT NULL, keyed_digest TEXT NOT NULL
);
CREATE TABLE alert (
    window TEXT NOT NULL, reason TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('open','resolved')),
    PRIMARY KEY (window,reason)
);
CREATE TABLE journal (
    seq INTEGER PRIMARY KEY,
    window TEXT NOT NULL, action TEXT NOT NULL, detail TEXT NOT NULL
);
"""


def connect(path, read_only=False):
    # Read and write callers both require an existing state file after initialization.
    uri = path.resolve(strict=True).as_uri() + ("?mode=ro" if read_only else "?mode=rw")
    db = sqlite3.connect(uri, uri=True, isolation_level=None, timeout=0)
    db.row_factory = sqlite3.Row
    try:
        if not read_only:
            db.execute("PRAGMA synchronous=FULL")
        return db
    except BaseException:
        db.close()
        raise


def initialize(path, first):
    require_day(first)
    with path.open("xb"):
        pass
    with closing(connect(path)) as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.executescript("BEGIN IMMEDIATE;\n" + SCHEMA)
        db.execute("INSERT INTO settings VALUES (?)", (first,))
        db.execute("COMMIT")


def calendar(db, through):
    first = require_day(db.execute("SELECT first_day FROM settings").fetchone()[0])
    cutoff = require_day(through)
    if cutoff < first:
        raise ValueError("The cutoff precedes the configured first window")
    return [(first + timedelta(days=offset)).isoformat() for offset in range((cutoff - first).days + 1)]


def record(db, day, action, detail):
    db.execute("INSERT INTO journal(window,action,detail) VALUES (?,?,?)", (day, action, detail))


def hold(db, day, reason):
    changed = db.execute(
        """INSERT INTO alert(window,reason,status) VALUES (?,?,'open')
           ON CONFLICT(window,reason) DO UPDATE SET status='open' WHERE status<>'open'""",
        (day, reason),
    ).rowcount
    if changed:
        record(db, day, "alert_opened", reason)
    return {"window": day, "outcome": "held", "reason": reason}


def resolve_alerts(db, day):
    alerts = db.execute("SELECT reason FROM alert WHERE window=? AND status='open' ORDER BY reason", (day,)).fetchall()
    for alert in alerts:
        record(db, day, "alert_resolved", alert["reason"])
    db.execute("UPDATE alert SET status='resolved' WHERE window=? AND status='open'", (day,))


def keyed_rows(db, day):
    return [tuple(row) for row in db.execute(
        "SELECT event_id,order_id,event_kind,net_cents FROM settlement WHERE window=? ORDER BY event_id",
        (day,),
    )]


def receipt_matches(db, day, receipt):
    rows = keyed_rows(db, day)
    return (len(rows), sum(row[-1] for row in rows), digest(rows)) == (
        receipt["row_count"], receipt["sum_cents"], receipt["keyed_digest"],
    )


def apply_window(db, source, day, checkpoint):
    existing = db.execute("SELECT * FROM completed WHERE window=?", (day,)).fetchone()
    if existing and not receipt_matches(db, day, existing):
        return hold(db, day, "output_receipt_mismatch")
    try:
        drop = validate_drop(source, day)
    except SourceIssue as exc:
        files_archived = not (source / f"{day}.csv").exists() and not (source / f"{day}.handoff.json").exists()
        if existing and exc.code == "missing_drop" and files_archived:
            # The durable receipt still verifies when its entire input pair has been archived.
            return {"window": day, "outcome": "already_complete"}
        return hold(db, day, "completed_source_changed" if existing else exc.code)

    if existing:
        if existing["source_sha256"] != drop.sha256:
            return hold(db, day, "completed_source_changed")
        resolve_alerts(db, day)
        return {"window": day, "outcome": "already_complete"}

    for event, *_ in drop.rows:
        if db.execute("SELECT 1 FROM settlement WHERE event_id=?", (event,)).fetchone():
            return hold(db, day, "event_already_materialized")

    db.executemany(
        "INSERT INTO settlement(event_id,order_id,event_kind,net_cents,window) VALUES (?,?,?,?,?)",
        ((*row, day) for row in drop.rows),
    )
    row_count = len(drop.rows)
    cents = sum(row[-1] for row in drop.rows)
    db.execute("INSERT INTO completed VALUES (?,?,?,?,?)", (day, drop.sha256, row_count, cents, digest(drop.rows)))
    resolve_alerts(db, day)
    record(db, day, "window_committed", str(row_count))
    if checkpoint:
        checkpoint(db, day)
    return {"window": day, "outcome": "committed", "rows": row_count, "net_cents": cents}


def run_window(path, source, day, checkpoint=None):
    require_day(day)
    db = None
    try:
        db = connect(path)
        db.execute("BEGIN IMMEDIATE")
    except sqlite3.OperationalError as exc:
        if db is not None:
            db.close()
        if (getattr(exc, "sqlite_errorcode", 0) & 0xFF) in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
            return {"window": day, "outcome": "busy"}
        raise
    with closing(db):
        try:
            first = db.execute("SELECT first_day FROM settings").fetchone()[0]
            if day < first:
                raise ValueError("The requested window precedes the calendar")
            result = apply_window(db, source, day, checkpoint)
            db.execute("COMMIT")
            return result
        except BaseException:
            db.execute("ROLLBACK")
            raise


def state(path, through):
    with closing(connect(path, read_only=True)) as db:
        db.execute("BEGIN")
        days = calendar(db, through)
        completed = {row["window"]: row for row in db.execute("SELECT * FROM completed WHERE window<=?", (through,))}
        missing = [day for day in days if day not in completed]
        invalid = [day for day, row in completed.items() if not receipt_matches(db, day, row)]
        return {"through": through, "due": len(days), "missing": missing, "invalid_receipts": sorted(invalid)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    setup = commands.add_parser("init")
    setup.add_argument("--db", type=Path, required=True)
    setup.add_argument("--first-day", required=True)
    for command, cutoff in (("status", "through"), ("run-window", "day"), ("catch-up", "through")):
        sub = commands.add_parser(command)
        sub.add_argument("--db", type=Path, required=True)
        sub.add_argument(f"--{cutoff}", required=True)
        if command != "status":
            sub.add_argument("--source", type=Path, required=True)
    args = parser.parse_args()
    if args.command == "init":
        initialize(args.db, args.first_day)
        return 0
    if args.command == "status":
        report = state(args.db, args.through)
        print(json.dumps(report))
        return HOLD_EXIT if report["invalid_receipts"] else 0
    if args.command == "run-window":
        outcomes = [run_window(args.db, args.source, args.day)]
    else:
        with closing(connect(args.db, read_only=True)) as db:
            dates = calendar(db, args.through)
        outcomes = []
        for day in dates:
            result = run_window(args.db, args.source, day)
            outcomes.append(result)
            if result["outcome"] == "busy":
                break
    print(json.dumps(outcomes))
    return (BUSY_EXIT if any(item["outcome"] == "busy" for item in outcomes)
            else HOLD_EXIT if any(item["outcome"] == "held" for item in outcomes) else 0)


if __name__ == "__main__":
    raise SystemExit(main())