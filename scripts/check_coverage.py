"""Show which `_batch_date` days every Delta table of the Lakehouse contains.

Run inside the Spark container (before a final end-to-end run or the holdout):
    spark-submit --master spark://spark-master:7077 --conf spark.log.level=WARN \
        /opt/workspace/scripts/check_coverage.py --start 2026-01-01 --end 2026-07-19

For every table under `bronze/`, `silver/`, `silver_quarantine/` and `gold/` it prints the row
count, the number of distinct `_batch_date` days and the first/last day. Daily tables whose
day count is lower than the expected range are flagged with `GAPS` (FX rates are weekday-only and
surveys pulse-only, quarantine tables only hold days with rejected rows, so these are
informational). Tables without `_batch_date` (full rebuilds
such as SCD2, FX daily, Gold marts) show `-`. Exit code is always 0: this is a report, not a gate.
"""

from __future__ import annotations

import argparse
from datetime import date

from pyspark.sql import functions as F

from scripts.check_idempotency import LAYERS, TABLE_FORMAT, _list_delta_tables
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

INFORMATIONAL = ("fx_rates", "employee_surveys", "survey_responses", "survey_answers")
FULL_LOADS = ("clients", "projects", "survey_questions")
REBUILT_AS_OF = ("silver_employees_scd2", "silver_fx_rates_daily")  # whole table rebuilt per run


def expected_days(start: str, end: str) -> int:
    return (date.fromisoformat(end) - date.fromisoformat(start)).days + 1


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", default="2026-01-01")
    parser.add_argument("--end", default="2026-07-19")
    parser.add_argument("--lakehouse-root", default=None)
    args = parser.parse_args()
    expected = expected_days(args.start, args.end)

    spark = get_spark_session("check-coverage")
    try:
        root = get_lakehouse_root(args.lakehouse_root)
        print(f"Expected daily range: {args.start} .. {args.end} ({expected} days)\n")
        print(f"{'table':<44} {'rows':>12} {'days':>6} {'first':>11} {'last':>11}  note")
        for layer in LAYERS:
            for name in _list_delta_tables(spark, join_path(root, layer)):
                df = spark.read.format(TABLE_FORMAT).load(join_path(root, layer, name))
                label = f"{layer}/{name}"
                if "_batch_date" not in df.columns:
                    print(f"{label:<44} {df.count():>12,} {'-':>6} {'-':>11} {'-':>11}  rebuilt")
                    continue
                in_range = df.filter(F.col("_batch_date").between(args.start, args.end))
                row = in_range.agg(
                    F.count(F.lit(1)).alias("rows"),
                    F.countDistinct("_batch_date").alias("days"),
                    F.min("_batch_date").alias("first"),
                    F.max("_batch_date").alias("last"),
                ).first()
                days = int(row["days"])
                if days == expected:
                    note = "complete"
                elif name in REBUILT_AS_OF:
                    note = "rebuilt as of the last processed day"
                elif name.endswith(FULL_LOADS):
                    note = "full load (latest snapshot)"
                elif layer == "silver_quarantine":
                    note = "only days with rejected rows"
                elif any(name.endswith(x) for x in INFORMATIONAL):
                    note = "partial (expected: weekday/pulse-only)"
                else:
                    note = f"GAPS ({expected - days} days missing)"
                print(
                    f"{label:<44} {int(row['rows']):>12,} {days:>6} "
                    f"{row['first']!s:>11} {row['last']!s:>11}  {note}"
                )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
