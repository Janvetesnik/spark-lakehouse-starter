"""Reporting-layer readiness check (Airflow task `refresh_reporting_layer`).

The Streamlit views read the Gold tables and `dq_audit_results` live with DuckDB
`delta_scan`, so there is no cache to refresh. Instead, this last DAG task verifies that the
dashboard will work for the batch that has just been loaded:

1. every table a view reads exists (FAIL otherwise: the view would show "not built yet");
2. it has every column the view uses (FAIL otherwise: the view would crash);
3. it is not empty (WARN only, e.g. no survey comments before the first pulse wave);
4. `dq_audit_results` has records for `batch_date` (FAIL otherwise: the DQ view has no data
   for the day).

The column contract mirrors the column lists of `reporting/*_metrics.py`;
`tests/test_reporting_check.py` fails when the two drift apart. A Gold table without a contract
entry (a new mart before its view exists) only gets the existence and non-empty checks.

Usage (inside the Spark / Airflow containers):
    spark-submit /opt/workspace/dq/reporting_check.py --batch-date 2026-07-19 \
        --tables gold_project_profitability,gold_project_summary
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

TABLE_FORMAT = "delta"
AUDIT_TABLE = "dq/dq_audit_results"

_FINANCE_MONEY = (
    "invoiced_revenue_eur",
    "credit_notes_eur",
    "net_revenue_eur",
    "labor_cost_eur",
    "gross_margin_eur",
)

_SEGMENTS = ("department", "seniority_level", "work_mode")
_HR_DRIVERS = (
    ("q02", "work_life_balance"),
    ("q03", "compensation_fairness"),
    ("q04", "manager_support"),
    ("q05", "career_growth"),
    ("q06", "role_clarity"),
    ("q07", "team_collaboration"),
    ("q08", "tools_and_processes"),
    ("q09", "leadership_vision"),
    ("q10", "recognition"),
)

# Relative table path -> columns its view reads (same order as in `reporting/*_metrics.py`).
REPORTING_CONTRACT: dict[str, tuple[str, ...]] = {
    # View 1 Finance & Project Profitability (`reporting/finance_metrics.py`)
    "gold/gold_project_profitability": (
        "project_id",
        "year_month",
        "client_id",
        "project_status",
        "budget_eur",
        *_FINANCE_MONEY,
        "billable_hours",
        "gross_margin_pct",
        "budget_utilization_pct",
    ),
    "gold/gold_project_summary": (
        "project_id",
        "client_id",
        "project_status",
        "budget_eur",
        *_FINANCE_MONEY,
        "billable_hours",
        "gross_margin_pct",
        "budget_utilization_pct",
    ),
    "gold/gold_department_finance": (
        "department",
        "category",
        "year_month",
        "total_expense_eur",
        "expense_count",
        "headcount",
        "billable_hours",
        "available_hours",
        "billable_utilization_pct",
    ),
    # View 3 CRM Client Engagement (`reporting/crm_metrics.py`)
    "gold/gold_client_engagement": (
        "client_id",
        "client_tier",
        "event_type",
        "event_date",
        "event_count",
        "avg_api_latency_ms",
        "critical_ticket_count",
        "pipeline_arr_delta_eur",
    ),
    # View 2 HR, Attrition & eNPS (`reporting/hr_metrics.py`)
    "gold/gold_hr_enps_analytics": (
        *_SEGMENTS,
        "survey_wave",
        "respondent_count",
        "promoter_count",
        "passive_count",
        "detractor_count",
        "enps_score",
        *(f"avg_{q}_{d}" for q, d in _HR_DRIVERS),
        *(f"answers_{q}_{d}" for q, d in _HR_DRIVERS),
        "headcount",
        "voluntary_leavers",
        "involuntary_leavers",
        "voluntary_attrition_rate",
        "involuntary_attrition_rate",
        "attrition_window_end",
        "attrition_window_complete",
    ),
    "gold/gold_employee_churn_features": (
        "emp_id",
        *_SEGMENTS,
        "compa_ratio",
        "churned_within_quarter",
        "label_churn_type",
        "label_window_end",
        "label_window_complete",
    ),
    # View 2 HR, NLP bonus section (`reporting/comment_metrics.py`)
    "gold/gold_survey_comment_sentiment": (
        "survey_id",
        "emp_id",
        "comment_source",
        "question_id",
        "dimension",
        "survey_wave",
        "department",
        "seniority_level",
        "work_mode",
        "comment_text",
        "sentiment_score",
        "sentiment_label",
        "topic",
    ),
    # View 4 Pipeline & DQ Health (`reporting/dq_metrics.py`)
    AUDIT_TABLE: (
        "run_id",
        "batch_date",
        "layer",
        "table_name",
        "check_name",
        "severity",
        "status",
        "failed_count",
        "total_count",
        "checked_at",
    ),
}


@dataclass(frozen=True)
class ReportingCheck:
    table: str
    check: str
    status: str  # PASS | WARN | FAIL
    detail: str = ""


def _load(spark: SparkSession, path: str, table_format: str) -> DataFrame | None:
    try:
        return spark.read.format(table_format).load(path)
    except Exception:  # noqa: BLE001 - a missing/unreadable table is a FAIL result, not a crash
        return None


def check_table(
    spark: SparkSession,
    root: str,
    table: str,
    batch_date: str,
    table_format: str = TABLE_FORMAT,
) -> list[ReportingCheck]:
    """Checks of one relative table path (`gold/<name>` or `dq/dq_audit_results`)."""
    df = _load(spark, join_path(root, *table.split("/")), table_format)
    if df is None:
        return [ReportingCheck(table, "exists", "FAIL", "table missing or unreadable")]
    results = [ReportingCheck(table, "exists", "PASS")]

    required = REPORTING_CONTRACT.get(table)
    if required is not None:
        missing = [c for c in required if c not in set(df.columns)]
        results.append(
            ReportingCheck(table, "view_columns", "FAIL", "missing: " + ", ".join(missing))
            if missing
            else ReportingCheck(table, "view_columns", "PASS", f"{len(required)} columns")
        )

    if df.limit(1).count() == 0:
        results.append(ReportingCheck(table, "non_empty", "WARN", "0 rows"))
    else:
        results.append(ReportingCheck(table, "non_empty", "PASS"))

    if table == AUDIT_TABLE and "batch_date" in df.columns:
        day_rows = df.filter(F.col("batch_date") == F.lit(batch_date).cast("date")).count()
        results.append(
            ReportingCheck(table, "audit_for_batch_date", "PASS", f"{day_rows} rows")
            if day_rows
            else ReportingCheck(table, "audit_for_batch_date", "FAIL", f"no rows for {batch_date}")
        )
    return results


def check_reporting_layer(
    spark: SparkSession,
    root: str,
    batch_date: str,
    gold_tables: Sequence[str],
    table_format: str = TABLE_FORMAT,
) -> list[ReportingCheck]:
    """All checks for the given Gold tables plus `dq_audit_results`."""
    tables = [f"gold/{t}" for t in gold_tables] + [AUDIT_TABLE]
    results: list[ReportingCheck] = []
    for table in tables:
        results.extend(check_table(spark, root, table, batch_date, table_format))
    return results


def report(results: Sequence[ReportingCheck], batch_date: str) -> bool:
    """Print the result table and summary; True when nothing FAILed."""
    width = max((len(r.table) for r in results), default=10)
    for r in results:
        print(f"{r.table:<{width}}  {r.check:<21} {r.status:<5} {r.detail}")
    counts = {s: sum(r.status == s for r in results) for s in ("PASS", "WARN", "FAIL")}
    print(
        f"Reporting check batch_date={batch_date}: "
        f"{counts['PASS']} PASS, {counts['WARN']} WARN, {counts['FAIL']} FAIL"
    )
    return counts["FAIL"] == 0


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Verify the tables the reporting views read.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier (logged).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument(
        "--tables",
        default=None,
        help="Comma-separated Gold tables (default: every Gold table in the contract).",
    )
    return parser.parse_args(argv)


def default_gold_tables() -> list[str]:
    return [t.split("/", 1)[1] for t in REPORTING_CONTRACT if t.startswith("gold/")]


def main(argv: Sequence[str] | None = None, spark: SparkSession | None = None) -> int:
    args = parse_args(argv)
    tables = (
        [t.strip() for t in args.tables.split(",") if t.strip()]
        if args.tables
        else default_gold_tables()
    )
    own_session = spark is None
    session = spark or get_spark_session("reporting-check")
    try:
        root = get_lakehouse_root(args.lakehouse_root)
        ok = report(check_reporting_layer(session, root, args.batch_date, tables), args.batch_date)
    finally:
        if own_session:
            session.stop()
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
