#!/usr/bin/env python3
"""Check the final lifecycle audit in sum.csv.

Usage: python3 scripts/verify_lifecycle.py <sum.csv> [logs-directory]
The optional directory lets the checker compare the exact enqueue timestamps
captured under the mutex against the CLOSING cut-off. Worker registration CSV
timestamps are not used as linearization timestamps, because they are logged
after the protected registration operation.
"""
import csv
import pathlib
import sys


def main(argv):
    if len(argv) not in (1, 2):
        print(__doc__, file=sys.stderr)
        return 2
    summary = pathlib.Path(argv[0])
    if not summary.is_file():
        print(f"VIOLATION: missing summary {summary}")
        return 2
    metrics = {}
    with summary.open(encoding="utf-8") as f:
        for line in f:
            if line.startswith("#") or line.startswith("metric,") or not line.strip():
                continue
            key, sep, value = line.strip().partition(",")
            if sep:
                metrics[key] = value

    required = (
        "state_open_ns", "state_closing_ns", "state_closed_ns",
        "resources_released_ns", "close_duration_ns",
        "accepted_at_closing", "extracted_at_closing", "pending_at_closing",
        "producers_at_closing", "consumers_at_closing",
        "accepted", "extracted", "pending",
    )
    errors = []
    if any(name not in metrics for name in required):
        errors.append("missing required lifecycle metrics: " +
                      ", ".join(k for k in required if k not in metrics))
    try:
        m = {key: int(metrics[key]) for key in required}
    except (KeyError, ValueError):
        for error in errors or ["non-integer lifecycle metric"]:
            print("VIOLATION:", error)
        return 1

    o, c, x, r = (m[n] for n in ("state_open_ns", "state_closing_ns",
                                    "state_closed_ns", "resources_released_ns"))
    if not (0 < o <= c <= x <= r):
        errors.append(f"invalid state timestamp order: OPEN={o}, CLOSING={c}, CLOSED={x}, released={r}")
    if m["close_duration_ns"] != r-c:
        errors.append("close_duration_ns differs from released - CLOSING")
    if m["accepted_at_closing"] != m["accepted"]:
        errors.append("accepted messages increased after the CLOSING cut-off")
    if m["accepted_at_closing"] != m["extracted_at_closing"] + m["pending_at_closing"]:
        errors.append("inconsistent CLOSING snapshot: accepted != extracted + pending")
    if m["pending"] != 0 or m["accepted"] != m["extracted"]:
        errors.append("closure did not drain all accepted messages")
    if m["extracted_at_closing"] > m["extracted"]:
        errors.append("extractions at CLOSING exceed final extractions")
    if m["producers_at_closing"] > 63 or m["consumers_at_closing"] > 63:
        errors.append("invalid number of participants at CLOSING")

    if len(argv) == 2:
        directory = pathlib.Path(argv[1])
        if not directory.is_dir():
            errors.append(f"missing logs directory {directory}")
        else:
            for path in sorted(directory.glob("p*.csv")):
                with path.open(encoding="utf-8", newline="") as f:
                    rows = csv.DictReader(f)
                    if rows.fieldnames is None or "event" not in rows.fieldnames:
                        continue
                    for row in rows:
                        if row.get("event") == "insert":
                            try:
                                at = int(row["t_ns"])
                            except (KeyError, ValueError, TypeError):
                                errors.append(f"invalid enqueue timestamp: {path}")
                                continue
                            if at > c:
                                errors.append(f"insert after cut-off at {at}: {path}")

    if errors:
        for error in errors:
            print("VIOLATION:", error)
        return 1
    print("LIFECYCLE VERIFIED: OPEN <= CLOSING <= CLOSED <= released; "
          "no accepted messages after cut-off; final buffer empty")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
