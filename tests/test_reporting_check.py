"""Tests for `dq/reporting_check.py` (Airflow task `refresh_reporting_layer`)."""

from __future__ import annotations

from datetime import date, datetime

import pytest
from pyspark.sql import SparkSession

from dq.reporting_check import (
    AUDIT_TABLE,
    REPORTING_CONTRACT,
    check_reporting_layer,
    default_gold_tables,
    main,
)
from spark_jobs.common.spark_session import join_path

DESC = "gold/gold_department_finance"


def _write(spark: SparkSession, root: str, table: str, columns: tuple[str, ...], rows: int) -> None:
    """Delta table with all-string `columns` (types do not matter for the contract)."""
    data = [tuple(f"{c}-{i}" for c in columns) for i in range(rows)]
    schema = ", ".join(f"{c} string" for c in columns)
    spark.createDataFrame(data, schema).write.format("delta").mode("overwrite").save(
        join_path(root, *table.split("/"))
    )


def _write_audit(spark: SparkSession, root: str, day: date) -> None:
    row = ("r1", day, "gold", "gold_department_finance", "unique_key", "ERROR", "PASS", 0, 5)
    spark.createDataFrame(
        [(*row, datetime(2026, 12, 7, 1, 0))],
        "run_id string, batch_date date, layer string, table_name string, check_name string, "
        "severity string, status string, failed_count long, total_count long, "
        "checked_at timestamp",
    ).write.format("delta").mode("overwrite").save(join_path(root, *AUDIT_TABLE.split("/")))


def _status(results, table: str, check: str) -> str:
    return next(r.status for r in results if r.table == table and r.check == check)


def test_contract_matches_the_views():
    """The contract must list exactly the columns the views read (fails on drift)."""
    fm = pytest.importorskip("reporting.finance_metrics")
    dm = pytest.importorskip("reporting.dq_metrics")
    cm = pytest.importorskip("reporting.comment_metrics")
    crm = pytest.importorskip("reporting.crm_metrics")
    hm = pytest.importorskip("reporting.hr_metrics")
    assert REPORTING_CONTRACT["gold/gold_client_engagement"] == crm.ENGAGEMENT_COLUMNS
    assert REPORTING_CONTRACT["gold/gold_project_profitability"] == fm.PROJECT_COLUMNS
    assert REPORTING_CONTRACT["gold/gold_project_summary"] == fm.SUMMARY_COLUMNS
    assert REPORTING_CONTRACT[DESC] == fm.DEPARTMENT_COLUMNS
    assert REPORTING_CONTRACT[AUDIT_TABLE] == dm.AUDIT_COLUMNS
    assert REPORTING_CONTRACT["gold/gold_hr_enps_analytics"] == hm.ENPS_COLUMNS
    assert REPORTING_CONTRACT["gold/gold_employee_churn_features"] == hm.CHURN_COLUMNS
    assert REPORTING_CONTRACT["gold/gold_survey_comment_sentiment"] == tuple(
        cm.prepare(None).columns
    )


def test_ready_layer_passes(spark: SparkSession, tmp_path):
    root = str(tmp_path)
    _write(spark, root, DESC, REPORTING_CONTRACT[DESC] + ("extra_col",), rows=2)
    _write_audit(spark, root, date(2026, 7, 19))

    results = check_reporting_layer(spark, root, "2026-07-19", ["gold_department_finance"])

    assert {r.status for r in results} == {"PASS"}
    assert _status(results, AUDIT_TABLE, "audit_for_batch_date") == "PASS"


def test_missing_table_column_and_audit_day_fail_empty_table_warns(spark: SparkSession, tmp_path):
    root = str(tmp_path)
    # finance mart without `headcount`; a new mart without a contract entry that is empty
    _write(spark, root, DESC, tuple(c for c in REPORTING_CONTRACT[DESC] if c != "headcount"), 1)
    _write(spark, root, "gold/gold_new_mart", ("id",), rows=0)
    _write_audit(spark, root, date(2026, 7, 18))  # audit only for the previous day

    results = check_reporting_layer(
        spark, root, "2026-07-19", ["gold_department_finance", "gold_new_mart", "gold_missing"]
    )

    view_columns = next(r for r in results if r.table == DESC and r.check == "view_columns")
    assert view_columns.status == "FAIL" and "headcount" in view_columns.detail
    assert _status(results, "gold/gold_new_mart", "non_empty") == "WARN"
    assert not any(r.table == "gold/gold_new_mart" and r.check == "view_columns" for r in results)
    assert _status(results, "gold/gold_missing", "exists") == "FAIL"
    assert _status(results, AUDIT_TABLE, "audit_for_batch_date") == "FAIL"


def test_cli_exit_codes(spark: SparkSession, tmp_path, capsys):
    root = str(tmp_path)
    _write(spark, root, DESC, REPORTING_CONTRACT[DESC], rows=1)
    _write_audit(spark, root, date(2026, 7, 19))
    args = ["--batch-date", "2026-07-19", "--lakehouse-root", root]

    assert main([*args, "--tables", "gold_department_finance"], spark=spark) == 0
    assert "0 FAIL" in capsys.readouterr().out
    # default = every Gold table of the contract; the others are missing here
    assert main(args, spark=spark) == 1
    assert set(default_gold_tables()) == {
        "gold_project_profitability",
        "gold_project_summary",
        "gold_department_finance",
        "gold_client_engagement",
        "gold_hr_enps_analytics",
        "gold_employee_churn_features",
        "gold_survey_comment_sentiment",
    }
