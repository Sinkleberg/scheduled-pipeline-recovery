"""Fixture-only worker. Exit abruptly after a window's transaction is prepared."""

import json
import os
from pathlib import Path
import sys
import time

from pipeline import run_window


def main():
    db, source, signals = (Path(item).resolve(strict=True) for item in sys.argv[1:4])
    day = sys.argv[4]

    def checkpoint(connection, window):
        rows = connection.execute("SELECT count(*) FROM settlement WHERE window=?", (window,)).fetchone()[0]
        markers = connection.execute("SELECT count(*) FROM completed WHERE window=?", (window,)).fetchone()[0]
        pending = connection.execute(
            "SELECT count(*) FROM journal WHERE window=? AND action='window_committed'", (window,),
        ).fetchone()[0]
        resolved = connection.execute(
            "SELECT count(*) FROM alert WHERE window=? AND status='resolved'", (window,),
        ).fetchone()[0]
        staged = signals / "ready.pending"
        staged.write_text(json.dumps(
            {"staged_rows": rows, "staged_markers": markers, "staged_journal": pending,
             "staged_alert_resolutions": resolved},
        ), encoding="utf-8")
        staged.replace(signals / "ready.json")
        deadline = time.monotonic() + 16
        while time.monotonic() < deadline:
            if (signals / "request-exit").is_file():
                os._exit(91)
            time.sleep(.025)
        raise TimeoutError("Crash fixture was not released")

    raise SystemExit(json.dumps(run_window(db, source, day, checkpoint)))


if __name__ == "__main__":
    main()