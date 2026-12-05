"""Gold marts `gold_project_profitability` and `gold_project_summary` (B4, Role B).

`docs/STUDENT_ASSIGNMENT.md` §4.2.C, KPI formulas exactly as `docs/SANITY_CHECKS.md` §2.

Inputs (Silver, `_batch_date <= batch_date`):
- `silver_invoices`: valid, non-orphan invoices with `project_id`, `issued_date`, signed
  `amount_eur` / `net_amount_eur`, `is_credit_note`;
- `silver_timesheets`: valid rows `ts_id, emp_id, project_id, work_date, hours`
  (`work_date <= batch_date`);
- `silver_employees_scd2`: closed intervals `[valid_from, valid_to]` with `hourly_rate_eur`;
- `silver_projects`: `project_id, client_id, budget_eur, status`.

`gold_project_profitability`, grain `(project_id, year_month)`:
- revenue is assigned to the month of `issued_date`, hours and cost to the month of `work_date`;
- `invoiced_revenue_eur` = sum of `amount_eur` of invoices (`is_credit_note = false`);
- `credit_notes_eur` = sum of `amount_eur` of credit notes (negative);
- `net_revenue_eur` = `invoiced_revenue_eur + credit_notes_eur` (= sum of `net_amount_eur`);
- `billable_hours` = sum of valid timesheet `hours`;
- `labor_cost_eur` = sum(`hours x hourly_rate_eur`), with the **point-in-time** rate of the SCD2
  version valid on `work_date` (`work_date BETWEEN valid_from AND valid_to`);
- `gross_margin_eur` = `net_revenue_eur - labor_cost_eur`;
- `gross_margin_pct` = `gross_margin_eur / net_revenue_eur x 100`, NULL if `net_revenue_eur = 0`;
- `budget_utilization_pct` = `labor_cost_eur / budget_eur x 100` (this month's labour), NULL if
  the budget is missing or 0.

`gold_project_summary`, grain `project_id` (the "overall project summary view"): the same
metrics over all months up to `batch_date`, for every project of `silver_projects` (projects
without activity get zeros), plus `first_month`, `last_month`, `active_months`.
`budget_utilization_pct` here is the total labour cost so far against the budget.

Idempotent: both marts are rebuilt from Silver on every run and overwritten.
"""

from __future__ import annotations

import argparse
import uuid
from dataclasses import replace

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from dq.checks import check_ratio_threshold, check_reconciliation, check_unique_key
from dq.framework import DQCheckResult, check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

TABLE_NAME = "gold_project_profitability"
SUMMARY_TABLE_NAME = "gold_project_summary"
GRAIN = ("project_id", "year_month")

METRIC_COLUMNS = (
    "invoiced_revenue_eur",
    "credit_notes_eur",
    "net_revenue_eur",
    "billable_hours",
    "labor_cost_eur",
    "gross_margin_eur",
    "gross_margin_pct",
    "budget_utilization_pct",
)
COUNT_COLUMNS = ("invoice_count", "credit_note_count", "timesheet_count")
OUTPUT_COLUMNS = (
    "project_id",
    "year_month",
    "client_id",
    "project_status",
    "budget_eur",
    *METRIC_COLUMNS,
    *COUNT_COLUMNS,
)
SUMMARY_COLUMNS = (
    "project_id",
    "client_id",
    "project_status",
    "budget_eur",
    *METRIC_COLUMNS,
    *COUNT_COLUMNS,
    "first_month",
    "last_month",
    "active_months",
)

EMPTY_INPUT_SCHEMAS: dict[str, T.StructType] = {
    "silver_invoices": T.StructType(
        [
            T.StructField("project_id", T.StringType()),
            T.StructField("issued_date", T.DateType()),
            T.StructField("amount_eur", T.DoubleType()),
            T.StructField("net_amount_eur", T.DoubleType()),
            T.StructField("is_credit_note", T.BooleanType()),
        ]
    ),
    "silver_timesheets": T.StructType(
        [
            T.StructField("ts_id", T.StringType()),
            T.StructField("emp_id", T.StringType()),
            T.StructField("project_id", T.StringType()),
            T.StructField("work_date", T.DateType()),
            T.StructField("hours", T.DoubleType()),
        ]
    ),
    "silver_employees_scd2": T.StructType(
        [
            T.StructField("emp_id", T.StringType()),
            T.StructField("hourly_rate_eur", T.DoubleType()),
            T.StructField("valid_from", T.DateType()),
            T.StructField("valid_to", T.DateType()),
        ]
    ),
    "silver_projects": T.StructType(
        [
            T.StructField("project_id", T.StringType()),
            T.StructField("client_id", T.StringType()),
            T.StructField("budget_eur", T.DoubleType()),
            T.StructField("status", T.StringType()),
        ]
    ),
}


def _year_month(column: str) -> Column:
    return F.date_format(F.col(column), "yyyy-MM")


def _pct(numerator: str, denominator: str) -> Column:
    """`numerator / denominator x 100`, NULL when the denominator is NULL or 0."""
    return F.when(
        F.col(denominator).isNotNull() & (F.col(denominator) != 0),
        F.round(F.col(numerator) / F.col(denominator) * 100, 2),
    )


# ---------------------------------------------------------------------------
# Building blocks (pure DataFrame logic, unit-testable without Delta)
# ---------------------------------------------------------------------------
def revenue_by_month(invoices: DataFrame) -> DataFrame:
    """`(project_id, year_month)` revenue split into invoiced revenue and credit notes."""
    credit = F.coalesce(F.col("is_credit_note"), F.col("amount_eur") < 0)
    return (
        invoices.withColumn("year_month", _year_month("issued_date"))
        .groupBy(*GRAIN)
        .agg(
            F.sum(F.when(~credit, F.col("amount_eur")).otherwise(0.0)).alias(
                "invoiced_revenue_eur"
            ),
            F.sum(F.when(credit, F.col("amount_eur")).otherwise(0.0)).alias("credit_notes_eur"),
            F.count(F.when(~credit, 1)).cast("long").alias("invoice_count"),
            F.count(F.when(credit, 1)).cast("long").alias("credit_note_count"),
        )
    )


def timesheets_with_rate(timesheets: DataFrame, employees_scd2: DataFrame) -> DataFrame:
    """Timesheets + the point-in-time `hourly_rate_eur` (NULL if no SCD2 version matches)."""
    t = timesheets.select("ts_id", "emp_id", "project_id", "work_date", "hours").alias("t")
    e = employees_scd2.select("emp_id", "hourly_rate_eur", "valid_from", "valid_to").alias("e")
    return t.join(
        e,
        (F.col("t.emp_id") == F.col("e.emp_id"))
        & F.col("t.work_date").between(F.col("e.valid_from"), F.col("e.valid_to")),
        "left",
    ).select(
        F.col("t.ts_id").alias("ts_id"),
        F.col("t.project_id").alias("project_id"),
        F.col("t.work_date").alias("work_date"),
        F.col("t.hours").alias("hours"),
        F.col("e.hourly_rate_eur").alias("hourly_rate_eur"),
    )


def labor_by_month(rated_timesheets: DataFrame) -> DataFrame:
    """`(project_id, year_month, billable_hours, labor_cost_eur, timesheet_count)`."""
    return (
        rated_timesheets.withColumn("year_month", _year_month("work_date"))
        .groupBy(*GRAIN)
        .agg(
            F.sum("hours").alias("billable_hours"),
            F.sum(F.col("hours") * F.col("hourly_rate_eur")).alias("labor_cost_eur"),
            F.count(F.lit(1)).cast("long").alias("timesheet_count"),
        )
    )


def _project_attributes(projects: DataFrame) -> DataFrame:
    return projects.select(
        "project_id",
        "client_id",
        F.col("status").alias("project_status"),
        F.col("budget_eur").cast("double").alias("budget_eur"),
    )


def _finish(df: DataFrame) -> DataFrame:
    """Fill missing sums with 0 and derive margin and percentages (SANITY_CHECKS §2.3)."""
    for col in ("invoiced_revenue_eur", "credit_notes_eur", "billable_hours", "labor_cost_eur"):
        df = df.withColumn(col, F.coalesce(F.col(col), F.lit(0.0)))
    for col in COUNT_COLUMNS:
        df = df.withColumn(col, F.coalesce(F.col(col), F.lit(0)).cast("long"))
    df = (
        df.withColumn("net_revenue_eur", F.col("invoiced_revenue_eur") + F.col("credit_notes_eur"))
        .withColumn("gross_margin_eur", F.col("net_revenue_eur") - F.col("labor_cost_eur"))
        .withColumn("gross_margin_pct", _pct("gross_margin_eur", "net_revenue_eur"))
        .withColumn("budget_utilization_pct", _pct("labor_cost_eur", "budget_eur"))
    )
    for col in (
        "invoiced_revenue_eur",
        "credit_notes_eur",
        "net_revenue_eur",
        "billable_hours",
        "labor_cost_eur",
        "gross_margin_eur",
    ):
        df = df.withColumn(col, F.round(F.col(col), 2))
    return df


def build_project_profitability(
    invoices: DataFrame,
    timesheets: DataFrame,
    employees_scd2: DataFrame,
    projects: DataFrame,
    batch_date: str,
) -> DataFrame:
    """`gold_project_profitability` at grain `(project_id, year_month)`."""
    cut = F.to_date(F.lit(batch_date))
    rated = timesheets_with_rate(timesheets.filter(F.col("work_date") <= cut), employees_scd2)
    mart = revenue_by_month(invoices).join(labor_by_month(rated), list(GRAIN), "full_outer")
    mart = mart.join(_project_attributes(projects), "project_id", "left")
    return _finish(mart).select(*OUTPUT_COLUMNS)


def build_project_summary(profitability: DataFrame, projects: DataFrame) -> DataFrame:
    """`gold_project_summary` at grain `project_id`, for every project (zeros if no activity)."""
    sums = ("invoiced_revenue_eur", "credit_notes_eur", "billable_hours", "labor_cost_eur")
    totals = profitability.groupBy("project_id").agg(
        *[F.sum(c).alias(c) for c in sums],
        *[F.sum(c).alias(c) for c in COUNT_COLUMNS],
        F.min("year_month").alias("first_month"),
        F.max("year_month").alias("last_month"),
        F.countDistinct("year_month").cast("long").alias("active_months"),
    )
    summary = _project_attributes(projects).join(totals, "project_id", "full_outer")
    summary = summary.withColumn(
        "active_months", F.coalesce(F.col("active_months"), F.lit(0)).cast("long")
    )
    return _finish(summary).select(*SUMMARY_COLUMNS)


# ---------------------------------------------------------------------------
# Job
# ---------------------------------------------------------------------------
def _read_silver(spark: SparkSession, root: str, table: str, batch_date: str) -> DataFrame:
    path = join_path(root, "silver", table)
    if not DeltaTable.isDeltaTable(spark, path):
        return spark.createDataFrame([], EMPTY_INPUT_SCHEMAS[table])
    df = spark.read.format("delta").load(path)
    if "_batch_date" in df.columns and table not in ("silver_employees_scd2", "silver_projects"):
        df = df.filter(F.col("_batch_date") <= F.to_date(F.lit(batch_date)))
    return df


def _write(df: DataFrame, path: str) -> None:
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)


def _named(result: DQCheckResult, suffix: str) -> DQCheckResult:
    """Give a reconciliation check a distinct name (two per table: invoices and timesheets)."""
    return replace(result, check_name=f"{result.check_name}_{suffix}")


def _sum_float(df: DataFrame, column: str) -> float:
    return float(df.agg(F.coalesce(F.sum(column), F.lit(0.0))).first()[0])


def _sum_of(df: DataFrame, column: str) -> int:
    return int(df.agg(F.coalesce(F.sum(column), F.lit(0))).first()[0])


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Rebuild `gold_project_profitability` + `gold_project_summary` as of `batch_date`."""
    root = get_lakehouse_root(lakehouse_root)
    run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"
    audit_path = join_path(root, "dq", "dq_audit_results")
    cut = F.to_date(F.lit(batch_date))

    invoices = _read_silver(spark, root, "silver_invoices", batch_date).cache()
    timesheets = (
        _read_silver(spark, root, "silver_timesheets", batch_date)
        .filter(F.col("work_date") <= cut)
        .cache()
    )
    employees = _read_silver(spark, root, "silver_employees_scd2", batch_date)
    projects = _read_silver(spark, root, "silver_projects", batch_date).cache()

    source_invoices = invoices.count()
    source_timesheets = timesheets.count()
    source_projects = projects.count()
    unrated = (
        timesheets_with_rate(timesheets, employees)
        .filter(F.col("hourly_rate_eur").isNull())
        .count()
    )

    def ctx(table: str) -> dict[str, str]:
        return {"run_id": run_id, "batch_date": batch_date, "layer": "gold", "table_name": table}

    # 1. gold_project_profitability
    mart = build_project_profitability(invoices, timesheets, employees, projects, batch_date)
    target = join_path(root, "gold", TABLE_NAME)
    _write(mart.withColumn("_gold_updated_at", F.current_timestamp()), target)
    stored = spark.read.format("delta").load(target).cache()
    stored_invoices = _sum_of(stored, "invoice_count") + _sum_of(stored, "credit_note_count")
    results: list[DQCheckResult] = [
        # hard
        check_not_null(stored, "project_id", **ctx(TABLE_NAME)),
        check_not_null(stored, "year_month", **ctx(TABLE_NAME)),
        check_unique_key(stored, list(GRAIN), **ctx(TABLE_NAME)),
        # every Silver invoice and timesheet lands in exactly one mart row (no silent loss)
        _named(
            check_reconciliation(source_invoices, stored_invoices, 0, **ctx(TABLE_NAME)),
            "invoices",
        ),
        _named(
            check_reconciliation(
                source_timesheets, _sum_of(stored, "timesheet_count"), 0, **ctx(TABLE_NAME)
            ),
            "timesheets",
        ),
        # soft: hours without a point-in-time rate are counted but add no labour cost
        check_ratio_threshold(
            unrated,
            source_timesheets,
            check_name="timesheets_without_point_in_time_rate",
            max_ratio=0.0,
            **ctx(TABLE_NAME),
        ),
        check_not_null(stored, "client_id", severity="WARN", **ctx(TABLE_NAME)),
    ]
    write_audit_results(spark, results, audit_path)
    all_results = list(results)

    # 2. gold_project_summary
    summary = build_project_summary(stored, projects)
    summary_target = join_path(root, "gold", SUMMARY_TABLE_NAME)
    _write(summary.withColumn("_gold_updated_at", F.current_timestamp()), summary_target)
    stored_summary = spark.read.format("delta").load(summary_target).cache()
    summary_results: list[DQCheckResult] = [
        check_not_null(stored_summary, "project_id", **ctx(SUMMARY_TABLE_NAME)),
        check_unique_key(stored_summary, ["project_id"], **ctx(SUMMARY_TABLE_NAME)),
        # every project of silver_projects has exactly one summary row
        _named(
            check_reconciliation(
                source_projects,
                stored_summary.join(
                    projects.select("project_id"), "project_id", "left_semi"
                ).count(),
                0,
                **ctx(SUMMARY_TABLE_NAME),
            ),
            "projects",
        ),
        # every timesheet counted in the monthly mart is also in the summary
        _named(
            check_reconciliation(
                source_timesheets,
                _sum_of(stored_summary, "timesheet_count"),
                0,
                **ctx(SUMMARY_TABLE_NAME),
            ),
            "timesheets",
        ),
    ]
    write_audit_results(spark, summary_results, audit_path)
    all_results += summary_results

    counts = {
        "rows": stored.count(),
        "projects": stored_summary.count(),
        "months": stored.select("year_month").distinct().count(),
        "invoices": source_invoices,
        "timesheets": source_timesheets,
        "timesheets_without_rate": unrated,
        "net_revenue_eur": round(float(_sum_float(stored_summary, "net_revenue_eur")), 2),
        "labor_cost_eur": round(float(_sum_float(stored_summary, "labor_cost_eur")), 2),
    }
    for df in (invoices, timesheets, projects, stored, stored_summary):
        df.unpersist()
    enforce_dq_gate(all_results)
    return counts


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Build gold_project_profitability and gold_project_summary."
    )
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = get_spark_session("gold-project-profitability")
    try:
        counts = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        summary = ", ".join(f"{k}={v}" for k, v in counts.items())
        print(f"[gold] {TABLE_NAME} + {SUMMARY_TABLE_NAME} batch_date={args.batch_date}: {summary}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
