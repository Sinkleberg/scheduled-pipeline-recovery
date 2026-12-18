import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from pipeline import initialize, run_window, state
from replay import publish, snapshot


DAY = "2026-01-12"
EVENT = "EVT-15001"
HEADER = "window,event_id,order_id,event_kind,net_cents\n"


def fixture(day=DAY, event=EVENT, amount=12000, rows=None, count=1, declared_amount=None):
    body = HEADER + (rows if rows is not None else f"{day},{event},000024,sale,{amount}\n")
    return {"window": day, "csv": body,
            "handoff": {"window": day, "row_count": count, "sum_cents": amount if declared_amount is None else declared_amount,
                        "sha256": hashlib.sha256(body.encode()).hexdigest()}}


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.db = self.root / "daily.sqlite"
        self.source = self.root / "inbox"
        self.source.mkdir()
        initialize(self.db, DAY)

    def test_gap_detection_reads_older_hole_below_later_success(self):
        later = "2026-01-14"
        publish([fixture(day=later)], self.source)
        self.assertEqual(run_window(self.db, self.source, later)["outcome"], "committed")
        self.assertEqual(state(self.db, later)["missing"], ["2026-01-12", "2026-01-13"])

    def test_same_input_and_successful_output_are_idempotent(self):
        publish([fixture()], self.source)
        self.assertEqual(run_window(self.db, self.source, DAY)["rows"], 1)
        before = snapshot(self.db)
        self.assertEqual(run_window(self.db, self.source, DAY)["outcome"], "already_complete")
        self.assertEqual(snapshot(self.db), before)
        self.assertEqual(before["keyed_rows"][0][2], "000024")

    def test_malformed_amount_opens_one_alert_without_materializing(self):
        content = f"{DAY},{EVENT},000024,sale,12.50\n"
        publish([fixture(rows=content)], self.source)
        for _ in range(2):
            self.assertEqual(run_window(self.db, self.source, DAY)["reason"], "malformed_csv")
        result = snapshot(self.db)
        self.assertEqual(result["alerts"], [[DAY, "malformed_csv", "open"]])
        self.assertEqual(result["journal"], [[DAY, "alert_opened", "malformed_csv"]])
        self.assertEqual(result["keyed_rows"], [])
        self.assertEqual(result["completed"], [])

    def test_producer_must_reconcile_after_the_hash_matches(self):
        publish([fixture(declared_amount=999)], self.source)
        self.assertEqual(run_window(self.db, self.source, DAY)["reason"], "source_control_mismatch")
        self.assertEqual(state(self.db, DAY)["missing"], [DAY])

    def test_already_materialized_id_cannot_leak_into_another_window(self):
        next_day = "2026-01-13"
        publish([fixture(), fixture(day=next_day)], self.source)
        run_window(self.db, self.source, DAY)
        self.assertEqual(run_window(self.db, self.source, next_day)["reason"], "event_already_materialized")
        self.assertEqual(len(snapshot(self.db)["keyed_rows"]), 1)

    def test_exception_after_staging_rolls_back_rows_receipt_and_outbox(self):
        self.assertEqual(run_window(self.db, self.source, DAY)["outcome"], "held")
        before = snapshot(self.db)
        publish([fixture()], self.source)

        def fail(db, day):
            self.assertEqual(db.execute("SELECT COUNT(*) FROM completed").fetchone()[0], 1)
            self.assertEqual(db.execute("SELECT status FROM alert").fetchone()[0], "resolved")
            raise RuntimeError("injected rollback")

        with self.assertRaisesRegex(RuntimeError, "injected"):
            run_window(self.db, self.source, DAY, fail)
        self.assertEqual(snapshot(self.db), before)
        self.assertEqual(run_window(self.db, self.source, DAY)["outcome"], "committed")
        self.assertEqual(snapshot(self.db)["alerts"], [[DAY, "missing_drop", "resolved"]])

    def test_changed_completed_source_cannot_replace_previous_rows(self):
        publish([fixture()], self.source)
        run_window(self.db, self.source, DAY)
        original = snapshot(self.db)
        publish([fixture(amount=16000)], self.source)
        self.assertEqual(run_window(self.db, self.source, DAY)["reason"], "completed_source_changed")
        after = snapshot(self.db)
        self.assertEqual(after["keyed_rows"], original["keyed_rows"])
        self.assertEqual(after["completed"], original["completed"])
        publish([fixture()], self.source)
        self.assertEqual(run_window(self.db, self.source, DAY)["outcome"], "already_complete")
        self.assertEqual(snapshot(self.db)["alerts"], [[DAY, "completed_source_changed", "resolved"]])

    def test_complete_archive_pair_is_different_from_partial_drop(self):
        ready = fixture()
        publish([ready], self.source)
        run_window(self.db, self.source, DAY)
        for filename in (f"{DAY}.csv", f"{DAY}.handoff.json"):
            (self.source / filename).rename(self.root / filename)
        self.assertEqual(run_window(self.db, self.source, DAY)["outcome"], "already_complete")
        (self.root / f"{DAY}.csv").rename(self.source / f"{DAY}.csv")
        self.assertEqual(run_window(self.db, self.source, DAY)["reason"], "completed_source_changed")


if __name__ == "__main__":
    unittest.main()