"""Backfill the daily Silver jobs (timesheets, CRM events, surveys) over a range in ONE session.

On the 2-core laptop every single-day call costs ~4 minutes of Delta overhead regardless of
the data size (measured: CRM ~3,000 rows/day and surveys with 0 rows/day both ~4 min/day), so:
- `timesheets` and `crm_events` run through their chunked functions (`run_chunk`,
  `transform_crm_events_chunk`): 31-day chunks, one Delta write per table and chunk, one audit
  write; unit-tested to give exactly the tables and audit of the day-by-day run;
- `surveys` runs the single-day job, but only on days that have a Bronze survey partition
  (pulse waves; days without surveys write nothing anyway).
Everything runs in one Spark session and is idempotent (re-running a range replaces it).

Run inside the Spark container (Bronze for the range and the Silver dimensions must exist:
`silver_employees_scd2` up to --end for timesheets, `silver_clients` for CRM events):
    spark-submit --master spark://spark-master:7077 --driver-memory 2g \
        --conf spark.log.level=WARN /opt/workspace/scripts/backfill_silver_days.py \
        --start 2026-01-01 --end 2026-07-19 --jobs timesheets,crm_events,surveys

A DQ gate failure stops the backfill on that day; fix it and resume with `--start <that day>`.
"""

from __future__ import annotations

import argparse
import time
from collections.abc import Callable

from pyspark.sql import SparkSession

from spark_jobs.bronze.common import chunked, iter_dates, validate_batch_date
from spark_jobs.common.spark_session import get_spark_session

JOBS = ("timesheets", "crm_events", "surveys")
CHUNKED = ("timesheets", "crm_events")
CHUNK_DAYS = 31


def _job(name: str) -> Callable[[SparkSession, str, str | None, str | None], dict[str, int]]:
    """Import lazily, so `--help` and the job list do not need the Spark modules."""
    if name == "timesheets":
        from spark_jobs.silver.transform_timesheets import run

        return lambda spark, day, root, run_id: run(spark, day, root, run_id)
    if name == "crm_events":
        from spark_jobs.silver.transform_crm_events import transform_crm_events

        return lambda spark, day, root, run_id: transform_crm_events(spark, day, root, run_id)
    if name == "surveys":
        from spark_jobs.silver.transform_surveys import transform_surveys

        return lambda spark, day, root, run_id: transform_surveys(spark, day, root, run_id)
    raise ValueError(f"unknown job {name!r}, choose from {', '.join(JOBS)}")


def _run_chunked(
    job: str, spark: SparkSession, days: list[str], root: str | None, run_id: str | None
) -> None:
    if job == "timesheets":
        from spark_jobs.silver.transform_timesheets import run_chunk
    else:
        from spark_jobs.silver.transform_crm_events import transform_crm_events_chunk as run_chunk

    for chunk in chunked(days, CHUNK_DAYS):
        chunk_started = time.monotonic()
        per_day = run_chunk(spark, chunk, root, run_id)
        for day in chunk:
            summary = ", ".join(f"{k}={v}" for k, v in per_day[day].items())
            print(f"[backfill] {job} {day}: {summary}", flush=True)
        print(
            f"[backfill] {job} chunk {chunk[0]} .. {chunk[-1]} done "
            f"({len(chunk)} days, {time.monotonic() - chunk_started:.0f} s)",
            flush=True,
        )


def _survey_days(spark: SparkSession, days: list[str], root: str | None) -> list[str]:
    """Days of the range that have a Bronze `employee_surveys` partition."""

    from spark_jobs.common.spark_session import get_lakehouse_root, join_path

    path = join_path(get_lakehouse_root(root), "bronze", "employee_surveys")
    present = {
        r["_batch_date"].isoformat()
        for r in spark.read.format("delta").load(path).select("_batch_date").distinct().collect()
    }
    return [d for d in days if d in present]


def parse_jobs(value: str) -> list[str]:
    jobs = [j.strip() for j in value.split(",") if j.strip()]
    unknown = [j for j in jobs if j not in JOBS]
    if unknown or not jobs:
        raise argparse.ArgumentTypeError(f"--jobs must be a subset of {','.join(JOBS)}")
    return jobs


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", required=True, help="First _batch_date (YYYY-MM-DD).")
    parser.add_argument("--end", required=True, help="Last _batch_date (YYYY-MM-DD), inclusive.")
    parser.add_argument("--jobs", type=parse_jobs, default=list(JOBS), help=",".join(JOBS))
    parser.add_argument("--lakehouse-root", default=None)
    parser.add_argument("--run-id", default=None)
    args = parser.parse_args(argv)

    days = list(iter_dates(validate_batch_date(args.start), args.end))
    spark = get_spark_session("silver-backfill-days")
    spark.sparkContext.setLogLevel("WARN")
    started = time.monotonic()
    try:
        for job in args.jobs:
            job_started = time.monotonic()
            if job in CHUNKED:
                _run_chunked(job, spark, days, args.lakehouse_root, args.run_id)
                minutes = (time.monotonic() - job_started) / 60
                print(f"[backfill] {job} done: {len(days)} days in {minutes:.1f} min", flush=True)
                continue
            run = _job(job)
            job_days = _survey_days(spark, days, args.lakehouse_root) if job == "surveys" else days
            print(f"[backfill] {job}: {len(job_days)} of {len(days)} days to process", flush=True)
            for i, day in enumerate(job_days, start=1):
                day_started = time.monotonic()
                counts = run(spark, day, args.lakehouse_root, args.run_id)
                spark.catalog.clearCache()
                summary = ", ".join(f"{k}={v}" for k, v in counts.items())
                print(
                    f"[backfill] {job} {day} ({i}/{len(job_days)}, "
                    f"{time.monotonic() - day_started:.0f} s): {summary}",
                    flush=True,
                )
            minutes = (time.monotonic() - job_started) / 60
            print(f"[backfill] {job} done: {len(job_days)} days in {minutes:.1f} min", flush=True)
    finally:
        spark.stop()
    print(f"[backfill] all done in {(time.monotonic() - started) / 60:.1f} min")


if __name__ == "__main__":
    main()
