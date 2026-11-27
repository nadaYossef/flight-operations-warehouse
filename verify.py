"""Exercise a real replay and verify warehouse and mart reconciliation."""

import argparse
import json
from pathlib import Path

import duckdb

from pipeline import ROOT, load, month_arg


def snapshot(data):
    with duckdb.connect(str(data / "flights.duckdb"), read_only=True) as db:
        rows = db.execute(
            """WITH fact AS (
                SELECT source_month, count(*) AS fact_count,
                       bit_xor(hash(f)) AS fact_digest
                FROM warehouse.fact_flight AS f GROUP BY source_month
            ), mart AS (
                SELECT flight_month, sum(reported_flights) AS mart_count,
                       sum(late_arrivals) AS late_arrivals,
                       sum(eligible_arrivals) AS eligible_arrivals,
                       sum(cancelled_flights) AS cancellations,
                       bit_xor(hash(m)) AS mart_digest
                FROM mart.route_monthly AS m GROUP BY flight_month
            )
            SELECT coalesce(b.source_month, f.source_month, m.flight_month),
                   b.source_rows, b.fact_rows, f.fact_count, m.mart_count,
                   m.late_arrivals, m.eligible_arrivals, m.cancellations,
                   f.fact_digest, m.mart_digest
            FROM ops.batch AS b
            FULL JOIN fact AS f ON b.source_month = f.source_month
            FULL JOIN mart AS m ON coalesce(b.source_month, f.source_month) = m.flight_month
            ORDER BY 1"""
        ).fetchall()
    if not rows:
        raise RuntimeError("Load at least one month before running verification.")
    for month, source, recorded, fact, mart, late, eligible, cancellations, *_ in rows:
        if None in (source, recorded, fact, mart) or not (
            source == recorded == fact == mart and 0 <= late <= eligible <= fact
            and 0 <= cancellations <= fact and cancellations + eligible <= fact
        ):
            raise RuntimeError(f"Reconciliation failed for {month}.")
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("month", type=month_arg)
    parser.add_argument("--data-dir", type=Path, default=ROOT / "data")
    parser.add_argument("--engine", choices=("duckdb", "spark"), default="duckdb")
    args = parser.parse_args()

    before = snapshot(args.data_dir)
    if args.month not in {row[0] for row in before}:
        raise RuntimeError("Load the replay month first.")
    unchanged = load(args.data_dir, args.month, args.engine, False, False)
    print(json.dumps(unchanged))
    if unchanged["status"] != "unchanged":
        raise RuntimeError("The archive or engine changed. Rerun verification against the new snapshot.")
    replay = load(args.data_dir, args.month, args.engine, True, False)
    print(json.dumps(replay))
    after = snapshot(args.data_dir)
    if before != after:
        raise RuntimeError("Replay changed fact or mart results.")
    print(f"Verified {len(after)} months and {sum(row[3] for row in after):,} flights.")


if __name__ == "__main__":
    main()
