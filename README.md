# Scheduled pipeline recovery

![Four highlighted dates on a January calendar represent the missed settlement windows recovered in a local replay.](evidence/cover.png)

## Buyer summary

This local settlement pipeline finds missed business dates, validates incoming exports, and catches up after an interruption. A competing writer is refused, and an abrupt exit rolls back staged settlement rows, the completion receipt, and the alert resolution together. In the fictional replay, four missed windows restored nine rows and $317.00 net, and independent checks caught two wrong event amounts that a total-only check would miss.

![Recovery board showing the six settlement windows and crash, overlap, and same-total controls](evidence/pipeline-recovery.png)

## Reproduce

Requires Python 3.11 or later and its standard library. Use fresh output paths. The replay produces SQLite files and process checkpoints in its scratch directory, with a separate portable JSON summary.

```sh
python -B -m unittest -v test_pipeline
python -B replay.py --scratch ../settlement-review --output ../settlement-review.json
python -B pipeline.py status --db ../settlement-review/settlements.sqlite --through 2026-01-17
python -B render.py --evidence ../settlement-review.json --output ../settlement-review.html
```

Each export consists of a dated CSV and a producer handoff with its expected window, row count, signed cents, and SHA-256. The pipeline verifies those inputs and commits one day's rows, keyed receipt, and alert changes in a single SQLite transaction. The verifier compares exact event IDs, order IDs, event kinds and cents against the [separate answer key](fixtures/answer.json). The outbox stores alert state locally. The expected CLI exits are 0 for success, 2 for held or invalid receipts and 75 when a writer already owns the database transaction. The status command lists missing dates on a successful read.

## Five-minute check

1. Open [the recovery board](evidence/recovery.html). Jan 13 is still missing on the first check even though Jan 14 had completed. Four missed days recover by the Jan 17 cutoff.
2. Run the reproduction commands. The guarded child staged two rows and a completion marker while a second process reported a busy database. After the first exited, both staged rows and the marker disappeared, and the alert remained open for the next run to resolve.
3. In [the saved result](evidence/recovery.json), compare thirteen final rows and $487.50 net against the answer key. The copied-database control swaps two event amounts and keeps that aggregate intact. Both the saved receipt check and independent key comparison flag the discrepancy.

## Scope

The demo uses a manually supplied inclusive cutoff, a single local SQLite database and fictional full-day exports. It deliberately stops at unavailable or malformed inputs and preserves confirmed prior output for review. The producer handoff is assumed to arrive through a trusted path. Real job scheduling, notification delivery, revision approvals, remote filesystems and production scale are outside the tested scope.