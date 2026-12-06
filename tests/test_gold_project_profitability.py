"""Tests for the Gold marts `gold_project_profitability` and `gold_project_summary` (B4)."""

from __future__ import annotations

from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession

from spark_jobs.common.spark_session import join_path
from spark_jobs.gold.build_project_profitability import (
    OUTPUT_COLUMNS,
    SUMMARY_COLUMNS,
    build_project_profitability,
    build_project_summary,
    run,
)

BATCH = "2026-02-15"
OPEN = date(9999, 12, 31)


def _invoices(spark: SparkSession):
    return spark.createDataFrame(
        [
            # P1, January: two invoices and one credit note
            ("I1", "P1", date(2026, 1, 5), 1000.0, False, date(2026, 1, 5)),
            ("I2", "P1", date(2026, 1, 20), 500.0, False, date(2026, 1, 20)),
            ("I3", "P1", date(2026, 1, 25), -200.0, True, date(2026, 1, 25)),
            # P1, February: only a credit note -> negative net revenue
            ("I4", "P1", date(2026, 2, 3), -100.0, True, date(2026, 2, 3)),
            # P2, January: revenue but no hours
            ("I5", "P2", date(2026, 1, 10), 300.0, False, date(2026, 1, 10)),
            # delivered after the batch date -> not part of the 2026-02-15 marts
            ("I6", "P1", date(2026, 2, 16), 999.0, False, date(2026, 2, 16)),
        ],
        "inv_id string, project_id string, issued_date date, amount_eur double, "
        "is_credit_note boolean, _batch_date date",
    ).selectExpr("*", "amount_eur AS net_amount_eur")


def _employees(spark: SparkSession):
    return spark.createDataFrame(
        [
            # E1 gets a raise on 2026-01-16: 50 -> 60 EUR/h (closed intervals)
            ("E1", 50.0, date(2026, 1, 1), date(2026, 1, 15)),
            ("E1", 60.0, date(2026, 1, 16), OPEN),
            ("E2", 40.0, date(2026, 1, 1), OPEN),
        ],
        "emp_id string, hourly_rate_eur double, valid_from date, valid_to date",
    )


def _timesheets(spark: SparkSession):
    return spark.createDataFrame(
        [
            ("T1", "E1", "P1", date(2026, 1, 15), 8.0, date(2026, 1, 15)),  # old rate 50
            ("T2", "E1", "P1", date(2026, 1, 16), 8.0, date(2026, 1, 16)),  # new rate 60
            ("T3", "E2", "P1", date(2026, 2, 2), 5.0, date(2026, 2, 2)),
            ("T4", "E2", "P3", date(2026, 2, 2), 2.0, date(2026, 2, 2)),  # P3: hours, no revenue
            ("T5", "E9", "P3", date(2026, 2, 3), 1.0, date(2026, 2, 3)),  # no SCD2 version
            ("T6", "E2", "P1", date(2026, 2, 16), 8.0, date(2026, 2, 16)),  # after batch date
        ],
        "ts_id string, emp_id string, project_id string, work_date date, hours double, "
        "_batch_date date",
    )


def _projects(spark: SparkSession):
    return spark.createDataFrame(
        [
            ("P1", "C1", 10000.0, "Active", date(2026, 2, 15)),
            ("P2", "C2", 0.0, "Planned", date(2026, 2, 15)),  # budget 0 -> utilization NULL
            ("P3", "C1", 2000.0, "Active", date(2026, 2, 15)),
            ("P4", "C3", 5000.0, "Planned", date(2026, 2, 15)),  # no activity at all
        ],
        "project_id string, client_id string, budget_eur double, status string, _batch_date date",
    )


def _mart(spark: SparkSession):
    from pyspark.sql import functions as F

    cut = F.to_date(F.lit(BATCH))
    return build_project_profitability(
        _invoices(spark).filter(F.col("_batch_date") <= cut),
        _timesheets(spark).filter(F.col("_batch_date") <= cut),
        _employees(spark),
        _projects(spark),
        BATCH,
    )


def _rows(df, *key):
    return {tuple(r[k] for k in key): r for r in df.collect()}


def test_revenue_credit_notes_and_point_in_time_labor_cost(spark):
    mart = _mart(spark)
    assert tuple(mart.columns) == OUTPUT_COLUMNS
    rows = _rows(mart, "project_id", "year_month")
    assert set(rows) == {("P1", "2026-01"), ("P1", "2026-02"), ("P2", "2026-01"), ("P3", "2026-02")}

    jan = rows[("P1", "2026-01")]
    assert (jan["invoiced_revenue_eur"], jan["credit_notes_eur"]) == (1500.0, -200.0)
    assert jan["net_revenue_eur"] == 1300.0
    assert (jan["invoice_count"], jan["credit_note_count"], jan["timesheet_count"]) == (2, 1, 2)
    # 8 h at the old rate (50) + 8 h at the new rate (60): the rate valid on work_date
    assert (jan["billable_hours"], jan["labor_cost_eur"]) == (16.0, 880.0)
    assert jan["gross_margin_eur"] == 420.0
    assert jan["gross_margin_pct"] == round(420.0 / 1300.0 * 100, 2)
    assert jan["budget_utilization_pct"] == round(880.0 / 10000.0 * 100, 2)
    assert (jan["client_id"], jan["project_status"], jan["budget_eur"]) == ("C1", "Active", 10000.0)


def test_safe_division_and_months_with_only_revenue_or_only_hours(spark):
    rows = _rows(_mart(spark), "project_id", "year_month")

    feb = rows[("P1", "2026-02")]  # only a credit note + 5 h of E2 (40 EUR/h)
    assert (feb["net_revenue_eur"], feb["labor_cost_eur"]) == (-100.0, 200.0)
    assert feb["gross_margin_eur"] == -300.0 and feb["gross_margin_pct"] == 300.0

    p2 = rows[("P2", "2026-01")]  # revenue, no hours, budget 0
    assert (p2["billable_hours"], p2["labor_cost_eur"], p2["gross_margin_pct"]) == (0.0, 0.0, 100.0)
    assert p2["budget_utilization_pct"] is None

    p3 = rows[("P3", "2026-02")]  # hours, no revenue -> gross_margin_pct NULL (net revenue 0)
    assert p3["net_revenue_eur"] == 0.0 and p3["gross_margin_pct"] is None
    # T5 has no SCD2 version: its hour is counted, but it adds no labour cost
    assert (p3["billable_hours"], p3["labor_cost_eur"], p3["timesheet_count"]) == (3.0, 80.0, 2)


def test_summary_covers_every_project_and_totals_match(spark):
    mart = _mart(spark)
    summary = build_project_summary(mart, _projects(spark))
    assert tuple(summary.columns) == SUMMARY_COLUMNS
    rows = _rows(summary, "project_id")
    assert set(rows) == {("P1",), ("P2",), ("P3",), ("P4",)}

    p1 = rows[("P1",)]
    assert (p1["net_revenue_eur"], p1["labor_cost_eur"], p1["gross_margin_eur"]) == (
        1200.0,
        1080.0,
        120.0,
    )
    assert p1["budget_utilization_pct"] == round(1080.0 / 10000.0 * 100, 2)
    assert (p1["first_month"], p1["last_month"], p1["active_months"]) == ("2026-01", "2026-02", 2)

    p4 = rows[("P4",)]  # no activity: zeros, NULL margin %
    assert (p4["net_revenue_eur"], p4["labor_cost_eur"], p4["active_months"]) == (0.0, 0.0, 0)
    assert p4["gross_margin_pct"] is None and p4["budget_utilization_pct"] == 0.0

    # totals of the summary = totals of the monthly mart
    def total(df, col):
        return round(sum(r[col] for r in df.collect()), 2)

    for col in ("net_revenue_eur", "labor_cost_eur", "billable_hours"):
        assert total(summary, col) == total(mart, col)


# ---------------------------------------------------------------------------
# End-to-end on Delta (runs in the Spark container)
# ---------------------------------------------------------------------------
def _save(df, lakehouse: Path, table: str) -> None:
    df.write.format("delta").mode("overwrite").save(join_path(str(lakehouse), "silver", table))


def test_run_writes_both_marts_and_gold_audit_idempotently(spark, tmp_path: Path):
    lakehouse = tmp_path / "lakehouse"
    _save(_invoices(spark), lakehouse, "silver_invoices")
    _save(_timesheets(spark), lakehouse, "silver_timesheets")
    _save(_employees(spark), lakehouse, "silver_employees_scd2")
    _save(_projects(spark), lakehouse, "silver_projects")

    first = run(spark, BATCH, lakehouse_root=str(lakehouse), run_id="r1")
    second = run(spark, BATCH, lakehouse_root=str(lakehouse), run_id="r2")
    assert first == second
    assert (first["rows"], first["projects"], first["months"]) == (4, 4, 2)
    assert (first["invoices"], first["timesheets"], first["timesheets_without_rate"]) == (5, 5, 1)
    assert (first["net_revenue_eur"], first["labor_cost_eur"]) == (1500.0, 1160.0)

    def load(*parts):
        return spark.read.format("delta").load(join_path(str(lakehouse), *parts))

    assert load("gold", "gold_project_profitability").count() == 4  # overwritten, not appended
    assert load("gold", "gold_project_summary").count() == 4

    audit = load("dq", "dq_audit_results").filter("layer = 'gold'")
    assert audit.filter("run_id <> 'r2'").count() == 0
    status = {(r["table_name"], r["check_name"]): r["status"] for r in audit.collect()}
    assert {t for t, _ in status} == {"gold_project_profitability", "gold_project_summary"}
    for table, check in (
        ("gold_project_profitability", "reconciliation_no_silent_loss_invoices"),
        ("gold_project_profitability", "reconciliation_no_silent_loss_timesheets"),
        ("gold_project_summary", "reconciliation_no_silent_loss_projects"),
        ("gold_project_summary", "reconciliation_no_silent_loss_timesheets"),
    ):
        assert status[(table, check)] == "PASS"
    assert status[("gold_project_profitability", "timesheets_without_point_in_time_rate")] == "WARN"
    assert audit.filter("status = 'FAIL'").count() == 0


def test_run_on_lakehouse_without_silver_tables_builds_empty_marts(spark, tmp_path: Path):
    counts = run(spark, BATCH, lakehouse_root=str(tmp_path / "empty"), run_id="r1")
    assert (counts["rows"], counts["projects"], counts["invoices"]) == (0, 0, 0)
