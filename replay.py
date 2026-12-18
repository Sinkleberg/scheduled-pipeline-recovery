"""Exercise and independently verify the fictional recurring settlement workflow."""

import argparse
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parent
CRASH_WINDOW = "2026-01-13"


def check(condition, label):
    if not condition:
        raise AssertionError(label)


def read_db(path):
    return closing(sqlite3.connect(path.resolve(strict=True).as_uri() + "?mode=ro", uri=True, timeout=2))


def scan(db, query):
    return [list(row) for row in db.execute(query)]


def snapshot(path):
    with read_db(path) as db:
        db.execute("BEGIN")
        return {
            "keyed_rows": scan(db, "SELECT window,event_id,order_id,event_kind,net_cents FROM settlement ORDER BY window,event_id"),
            "completed": scan(db, "SELECT window,row_count,sum_cents,keyed_digest,source_sha256 FROM completed ORDER BY window"),
            "alerts": scan(db, "SELECT window,reason,status FROM alert ORDER BY window,reason"),
            "journal": scan(db, "SELECT window,action,detail FROM journal ORDER BY seq"),
        }


def rows_by_key(rows):
    result = {row[1]: row for row in rows}
    check(len(rows) == len(result), "Duplicate downstream event keys")
    return result


def mismatches(rows, answer):
    actual, expected = rows_by_key(rows), rows_by_key(answer)
    return sorted(key for key in actual.keys() | expected.keys() if actual.get(key) != expected.get(key))


def publish(drops, directory):
    for fixture in drops:
        day = fixture["window"]
        for name, contents in (
            (day + ".csv", fixture["csv"].encode("utf-8")),
            (day + ".handoff.json", json.dumps(fixture["handoff"]).encode("utf-8")),
        ):
            temporary = directory / (name + ".pending")
            with temporary.open("xb") as file:
                file.write(contents)
            os.replace(temporary, directory / name)


def invoke(*args, expected=0):
    command = [sys.executable, "-B", str(ROOT / "pipeline.py"), *map(str, args)]
    result = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, timeout=20)
    check(result.returncode == expected, f"Unexpected command exit {result.returncode}: {result.stderr}")
    return json.loads(result.stdout) if result.stdout.strip() else None


def crash_with_competitor(db, inputs, signals):
    before = snapshot(db)
    signals.mkdir()
    process = subprocess.Popen(
        [sys.executable, "-B", str(ROOT / "crash_worker.py"), str(db), str(inputs), str(signals), CRASH_WINDOW],
        cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )
    try:
        deadline = time.monotonic() + 10
        ready = signals / "ready.json"
        while not ready.is_file():
            if process.poll() is not None:
                _, error = process.communicate(timeout=3)
                raise RuntimeError(f"Crash fixture stopped before its checkpoint: {error}")
            if time.monotonic() >= deadline:
                raise TimeoutError("Crash fixture never prepared the transaction")
            time.sleep(.025)

        staged = json.loads(ready.read_text(encoding="utf-8"))
        check(staged == {"staged_rows": 2, "staged_markers": 1, "staged_journal": 1,
                         "staged_alert_resolutions": 1}, "Worker did not stage the full write")
        check(snapshot(db) == before, "A separate reader saw uncommitted records")
        duplicate = invoke("run-window", "--db", db, "--source", inputs, "--day", CRASH_WINDOW, expected=75)
        check(duplicate == [{"window": CRASH_WINDOW, "outcome": "busy"}], "Overlapping process was not refused")
        (signals / "request-exit").touch(exist_ok=False)
        _, error = process.communicate(timeout=8)
        check(process.returncode == 91, f"Expected abrupt worker exit: {error}")
        intact = snapshot(db) == before
        check(intact, "Interrupted transaction left visible rows, alert or completion changes")
        return {"competitor": duplicate[0]["outcome"], "worker_exit": process.returncode,
                **staged, "visible_rows_after_crash": 0, "visible_marker_after_crash": False,
                "database_state_unchanged": intact, "alert_preserved_open": [CRASH_WINDOW, "missing_drop", "open"] in before["alerts"]}
    finally:
        if process.poll() is None:
            process.kill()
            process.communicate(timeout=5)


def corrupt_same_total(original, control, inputs, answer, final_rows):
    with read_db(original) as source, closing(sqlite3.connect(control)) as copy:
        source.backup(copy)
        old, new = answer["corrupt_keys"]
        amounts = [copy.execute("SELECT net_cents FROM settlement WHERE event_id=?", (key,)).fetchone()[0]
                   for key in (old, new)]
        copy.execute("UPDATE settlement SET net_cents=? WHERE event_id=?", (amounts[1], old))
        copy.execute("UPDATE settlement SET net_cents=? WHERE event_id=?", (amounts[0], new))
        copy.commit()

    altered = snapshot(control)
    diff = mismatches(altered["keyed_rows"], final_rows)
    same_total = sum(row[-1] for row in altered["keyed_rows"]) == answer["final_total_cents"]
    check(same_total and diff == answer["corrupt_keys"], "Same-total control did not change the expected event keys")
    status = invoke("status", "--db", control, "--through", answer["through"], expected=2)
    check(status["invalid_receipts"] == [CRASH_WINDOW] and not status["missing"],
          "The completed receipt hid a keyed mismatch")
    held = invoke("run-window", "--db", control, "--source", inputs, "--day", CRASH_WINDOW, expected=2)
    check(held == [{"window": CRASH_WINDOW, "outcome": "held", "reason": "output_receipt_mismatch"}],
          "The catch-up accepted the corrupt completed window")
    after = snapshot(control)
    check(after["keyed_rows"] == altered["keyed_rows"] and after["completed"] == altered["completed"],
          "The corrupted example was overwritten without review")
    return {"sum_unchanged": same_total, "mismatching_event_ids": diff,
            "completed_receipt_rejected": True, "alert_reason": held[0]["reason"]}


def run(directory):
    directory.mkdir()
    directory = directory.resolve(strict=True)
    inputs = directory / "exports"
    inputs.mkdir()
    db = directory / "settlements.sqlite"
    producer = json.loads((ROOT / "fixtures/producer.json").read_text(encoding="utf-8"))
    answer = json.loads((ROOT / "fixtures/answer.json").read_text(encoding="utf-8"))
    cutoff = answer["through"]
    publish(producer["initial"], inputs)
    invoke("init", "--db", db, "--first-day", "2026-01-12")
    for scheduled in ("2026-01-12", "2026-01-14"):
        result = invoke("run-window", "--db", db, "--source", inputs, "--day", scheduled)
        check(result[0]["outcome"] == "committed", "Historical scheduled window did not commit")

    pre = invoke("status", "--db", db, "--through", cutoff)
    check(pre["missing"] == answer["missing_initially"] and not pre["invalid_receipts"],
          "Initial schedule did not discover all gaps")
    no_feed = invoke("run-window", "--db", db, "--source", inputs, "--day", CRASH_WINDOW, expected=2)
    check(no_feed[0]["reason"] == "missing_drop", "Missing older source did not open an alert")
    publish(producer["recover_first"], inputs)
    crash = crash_with_competitor(db, inputs, directory / "signals")
    check(crash["alert_preserved_open"], "The outbox alert was not open after rollback")
    attempt = invoke("catch-up", "--db", db, "--source", inputs, "--through", cutoff, expected=2)
    check([row["window"] for row in attempt if row["outcome"] == "committed"] == [CRASH_WINDOW],
          "Older skipped window was not caught up on restart")
    before_patches = snapshot(db)
    expected_alerts = [pair + ["resolved" if pair[0] == CRASH_WINDOW else "open"] for pair in answer["alerts_expected"]]
    check(before_patches["alerts"] == expected_alerts, "Expected outbox alerts were not opened or resolved once")
    invoke("catch-up", "--db", db, "--source", inputs, "--through", cutoff, expected=2)
    check(snapshot(db) == before_patches, "Retry created duplicate outbox events or settlements")

    publish(producer["repairs"], inputs)
    recovered = invoke("catch-up", "--db", db, "--source", inputs, "--through", cutoff)
    after = snapshot(db)
    check(mismatches(after["keyed_rows"], answer["keyed_settlements"]) == [], "Settlements do not match independent keyed answer")
    check([row[:3] for row in after["completed"]] == answer["window_counts_and_totals"],
          "Window totals and counts do not reconcile")
    check(sum(row[-1] for row in after["keyed_rows"]) == answer["final_total_cents"], "Signed aggregate changed")
    check(after["alerts"] == [pair + ["resolved"] for pair in answer["alerts_expected"]],
          "Repair did not resolve the expected local outbox alerts")
    repeat = invoke("catch-up", "--db", db, "--source", inputs, "--through", cutoff)
    check(all(row["outcome"] == "already_complete" for row in repeat) and snapshot(db) == after,
          "A successful replay changed durable records")
    post = invoke("status", "--db", db, "--through", cutoff)
    check(not post["missing"] and not post["invalid_receipts"], "Final schedule has missing or corrupted windows")
    with read_db(db) as connection:
        check(connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok", "SQLite integrity check failed")
    check(any(item["window"] == "2026-01-18" for item in producer["initial"]), "Missing future-window fixture")
    faulty = corrupt_same_total(db, directory / "false-success.sqlite", inputs, answer, after["keyed_rows"])

    committed = [row for row in attempt + recovered if row["outcome"] == "committed"]
    return {
        "summary": {
            "windows_checked": pre["due"],
            "missed_windows": len(pre["missing"]),
            "recovered_windows": len(committed),
            "recovered_rows": sum(row["rows"] for row in committed),
            "recovered_cents": sum(row["net_cents"] for row in committed),
            "final_rows": len(after["keyed_rows"]),
            "final_net_cents": sum(row[-1] for row in after["keyed_rows"]),
            "open_alerts_after_repair": sum(row[-1] == "open" for row in after["alerts"]),
            "resolved_alerts": sum(row[-1] == "resolved" for row in after["alerts"]),
        },
        "before": pre,
        "first_catch_up": attempt,
        "crash_and_overlap": crash,
        "local_alerts": after["alerts"],
        "alerts_repeated_without_duplicates": True,
        "after_repair": post,
        "window_totals": [row[:3] for row in after["completed"]],
        "idempotent_replay": {"unchanged": snapshot(db) == after, "windows_checked": len(repeat)},
        "false_success_control": faulty,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scratch", type=Path, required=True, help="new directory for the local input and database fixtures")
    parser.add_argument("--output", type=Path, help="new path for the portable JSON result")
    args = parser.parse_args()
    if args.output and (args.output.exists() or args.output.is_symlink()):
        parser.error("output path must be new")
    evidence = run(args.scratch)
    if args.output:
        with args.output.open("x", encoding="utf-8", newline="\n") as file:
            json.dump(evidence, file, indent=2)
            file.write("\n")
    print(json.dumps(evidence["summary"]))


if __name__ == "__main__":
    main()