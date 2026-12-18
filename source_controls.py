"""Validate a frozen daily settlement export and its producer handoff."""

from dataclasses import dataclass
from datetime import date
import csv
import hashlib
import io
import json
from pathlib import Path
import re


HEADER = ["window", "event_id", "order_id", "event_kind", "net_cents"]
MAX_INPUT_BYTES = 2_000_000


class SourceIssue(Exception):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class Drop:
    sha256: str
    rows: list[tuple[str, str, str, int]]


def require_day(value):
    parsed = date.fromisoformat(value)
    if parsed.isoformat() != value:
        raise ValueError("Use an ISO calendar date")
    return parsed


def digest(rows):
    canonical = json.dumps(sorted(rows), separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(canonical.encode("ascii")).hexdigest()


def read_bounded(path, maximum):
    with path.open("rb") as file:
        data = file.read(maximum + 1)
    if len(data) > maximum:
        raise SourceIssue("input_too_large")
    return data


def validate_drop(source: Path, day: str) -> Drop:
    require_day(day)
    try:
        data = read_bounded(source / f"{day}.csv", MAX_INPUT_BYTES)
        receipt = json.loads(read_bounded(source / f"{day}.handoff.json", 4096).decode("utf-8"))
    except FileNotFoundError as exc:
        raise SourceIssue("missing_drop") from exc
    except (UnicodeError, ValueError) as exc:
        raise SourceIssue("invalid_handoff") from exc

    if (
        not isinstance(receipt, dict) or set(receipt) != {"window", "row_count", "sum_cents", "sha256"}
        or receipt["window"] != day or type(receipt["row_count"]) is not int or receipt["row_count"] < 0
        or type(receipt["sum_cents"]) is not int or not isinstance(receipt["sha256"], str)
        or not re.fullmatch(r"[0-9a-f]{64}", receipt["sha256"])
    ):
        raise SourceIssue("invalid_handoff")
    checksum = hashlib.sha256(data).hexdigest()
    if checksum != receipt["sha256"]:
        raise SourceIssue("source_fingerprint_mismatch")

    accepted, seen = [], set()
    try:
        reader = csv.reader(io.StringIO(data.decode("utf-8"), newline=""), strict=True)
        if next(reader, None) != HEADER:
            raise SourceIssue("malformed_csv")
        for row in reader:
            if len(row) != len(HEADER):
                raise SourceIssue("malformed_csv")
            window, event, order, kind, amount = row
            if (window != day or not re.fullmatch(r"EVT-[0-9]{5}", event)
                    or not re.fullmatch(r"[0-9]{6}", order) or not re.fullmatch(r"-?[0-9]{1,9}", amount)):
                raise SourceIssue("malformed_csv")
            cents = int(amount)
            if not ((kind == "sale" and cents > 0) or (kind == "return" and cents < 0)):
                raise SourceIssue("malformed_csv")
            if event in seen:
                raise SourceIssue("duplicate_source_event")
            seen.add(event)
            accepted.append((event, order, kind, cents))
    except (UnicodeError, csv.Error) as exc:
        raise SourceIssue("malformed_csv") from exc
    if len(accepted) != receipt["row_count"] or sum(row[-1] for row in accepted) != receipt["sum_cents"]:
        raise SourceIssue("source_control_mismatch")
    return Drop(checksum, accepted)