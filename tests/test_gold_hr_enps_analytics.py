"""Tests for the Gold mart `gold_hr_enps_analytics` (Role A)."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

from pyspark.sql import SparkSession

from spark_jobs.common.spark_session import join_path
from spark_jobs.gold.build_hr_enps_analytics import (
    OUTPUT_COLUMNS,
    build_hr_enps_analytics,
    run,
)

BATCH = "2026-04-30"  # wave 1 quarter (until 2026-04-08) complete, wave 2 quarter still open
OPEN = date(9999, 12, 31)
HIRED = date(2020, 1, 1)
SCD2_DDL = (
    "emp_id string, valid_from date, valid_to date, department string, seniority_level string, "
    "work_mode string, hourly_rate_eur double, is_active boolean, hire_date date, "
    "termination_date date, churn_type string, first_snapshot_date date, is_current boolean"
)


def _v(emp, start, end, dept, sen, mode, active=True, term=None, churn=None, hire=HIRED, seen=None):
    """One SCD2 version; `seen` = first snapshot of the version (default: `start`)."""
    first_seen = seen or (date(2026, 1, 1) if start < date(2026, 1, 1) else start)
    return (emp, start, end, dept, sen, mode, 80.0, active, hire, term, churn, first_seen,
            end == OPEN)  # fmt: skip


def _employees(spark: SparkSession):
    return spark.createDataFrame(
        [
            # E1 moves from Sales to Data on 2026-02-02 (point-in-time segment per wave)
            _v("E1", HIRED, date(2026, 2, 1), "Sales", "Mid", "Remote"),
            _v("E1", date(2026, 2, 2), OPEN, "Data", "Mid", "Remote"),
            # E2 leaves voluntarily on 2026-03-01 (inside both wave quarters)
            _v("E2", HIRED, date(2026, 2, 28), "Sales", "Mid", "Remote"),
            _v("E2", date(2026, 3, 1), OPEN, "Sales", "Mid", "Remote", False, date(2026, 3, 1),
               "voluntary"),
            # E3 is let go on 2026-04-20: after the wave 1 quarter, inside the wave 2 quarter
            _v("E3", HIRED, date(2026, 4, 19), "Sales", "Mid", "Remote"),
            _v("E3", date(2026, 4, 20), OPEN, "Sales", "Mid", "Remote", False, date(2026, 4, 20),
               "involuntary"),
            # E4 joins on 2026-02-01: only in the wave 2 headcount
            _v("E4", date(2026, 2, 1), OPEN, "Data", "Senior", "Onsite", hire=date(2026, 2, 1)),
            # E5 leaves on 2026-05-05, i.e. AFTER the batch date: must not be visible yet
            _v("E5", HIRED, date(2026, 5, 4), "Sales", "Mid", "Remote"),
            _v("E5", date(2026, 5, 5), OPEN, "Sales", "Mid", "Remote", False, date(2026, 5, 5),
               "voluntary"),
        ],
        SCD2_DDL,
    )  # fmt: skip


def _responses(spark: SparkSession):
    def r(sid, emp, wave, ts, score):
        return (sid, emp, wave, ts, ts.date(), score, ts.date())

    return spark.createDataFrame(
        [
            r("S1", "E1", 1, datetime(2026, 1, 10, 9), 10),
            r("S2a", "E2", 1, datetime(2026, 1, 11, 9), 7),  # replaced by S2b (same wave)
            r("S2b", "E2", 1, datetime(2026, 1, 12, 9), 9),
            r("S9", "X9", 1, datetime(2026, 1, 13, 9), 0),  # no SCD2 version -> Unknown
            r("S4", "E1", 2, datetime(2026, 2, 21, 9), 3),
            r("S5", "E4", 2, datetime(2026, 2, 22, 9), 8),
        ],
        "survey_id string, emp_id string, survey_wave int, submitted_at timestamp, "
        "submitted_date date, enps_score int, _batch_date date",
    )


def _answers(spark: SparkSession):
    rows = [
        ("S1", "Q01", 10), ("S1", "Q02", 4), ("S1", "Q03", 2),
        ("S2a", "Q02", 5),  # answer of the replaced response: ignored
        ("S2b", "Q02", 2),
        ("S9", "Q02", 3),
        ("S4", "Q02", 1),
        ("S5", "Q02", 5), ("S5", "Q10", 4),
    ]  # fmt: skip
    return spark.createDataFrame(
        [(s, q, v, date(2026, 1, 10)) for s, q, v in rows],
        "survey_id string, question_id string, numeric_score int, _batch_date date",
    )


def _mart(spark: SparkSession, batch: str = BATCH) -> dict[tuple, dict]:
    df = build_hr_enps_analytics(
        spark, _responses(spark), _answers(spark), _employees(spark), batch
    )
    assert tuple(df.columns[: len(OUTPUT_COLUMNS)]) == OUTPUT_COLUMNS
    return {
        (r["department"], r["seniority_level"], r["work_mode"], r["survey_wave"]): r.asDict()
        for r in df.collect()
    }


def test_grain_and_point_in_time_segments(spark):
    m = _mart(spark)
    assert set(m) == {
        ("Sales", "Mid", "Remote", 1),
        ("Unknown", "Unknown", "Unknown", 1),
        ("Data", "Mid", "Remote", 2),  # E1 after the move
        ("Data", "Senior", "Onsite", 2),
        ("Sales", "Mid", "Remote", 2),  # headcount only, no respondents
    }
    assert m[("Sales", "Mid", "Remote", 1)]["wave_start_date"] == date(2026, 1, 9)


def test_enps_score_uses_latest_response_per_employee_and_wave(spark):
    m = _mart(spark)
    sales_w1 = m[("Sales", "Mid", "Remote", 1)]
    # S1 = 10 and S2b = 9 (S2a = 7 replaced): 2 promoters of 2 respondents
    assert (sales_w1["respondent_count"], sales_w1["promoter_count"]) == (2, 2)
    assert (sales_w1["enps_score"], sales_w1["avg_enps_rating"]) == (100.0, 9.5)
    unknown = m[("Unknown", "Unknown", "Unknown", 1)]
    assert (unknown["detractor_count"], unknown["enps_score"]) == (1, -100.0)
    data_senior = m[("Data", "Senior", "Onsite", 2)]
    assert (data_senior["passive_count"], data_senior["enps_score"]) == (1, 0.0)
    assert m[("Sales", "Mid", "Remote", 2)]["enps_score"] is None  # nobody answered


def test_driver_averages_and_answer_counts(spark):
    m = _mart(spark)
    sales_w1 = m[("Sales", "Mid", "Remote", 1)]
    assert (sales_w1["avg_q02_work_life_balance"], sales_w1["answers_q02_work_life_balance"]) == (
        3.0,
        2,
    )
    assert sales_w1["avg_q03_compensation_fairness"] == 2.0
    assert sales_w1["avg_q10_recognition"] is None
    assert sales_w1["answers_q10_recognition"] == 0
    data_senior = m[("Data", "Senior", "Onsite", 2)]
    assert (data_senior["avg_q02_work_life_balance"], data_senior["avg_q10_recognition"]) == (
        5.0,
        4.0,
    )


def test_attrition_within_quarter_after_wave_start(spark):
    m = _mart(spark)
    sales_w1 = m[("Sales", "Mid", "Remote", 1)]
    # cohort on 2026-01-09: E1, E2, E3, E5; only E2 leaves before 2026-04-09
    assert (sales_w1["headcount"], sales_w1["voluntary_leavers"]) == (4, 1)
    assert (sales_w1["voluntary_attrition_rate"], sales_w1["involuntary_attrition_rate"]) == (
        25.0,
        0.0,
    )
    assert (sales_w1["attrition_window_end"], sales_w1["attrition_window_complete"]) == (
        date(2026, 4, 8),
        True,
    )
    sales_w2 = m[("Sales", "Mid", "Remote", 2)]
    # cohort on 2026-02-20: E2, E3, E5 (E1 is in Data by then); E5's exit is not known yet
    assert (
        sales_w2["headcount"],
        sales_w2["voluntary_leavers"],
        sales_w2["involuntary_leavers"],
    ) == (
        3,
        1,
        1,
    )
    assert sales_w2["voluntary_attrition_rate"] == 33.33
    assert (sales_w2["attrition_window_end"], sales_w2["attrition_window_complete"]) == (
        date(2026, 4, 30),
        False,
    )
    assert m[("Data", "Senior", "Onsite", 2)]["headcount"] == 1  # E4 hired before wave 2
    assert m[("Unknown", "Unknown", "Unknown", 1)]["voluntary_attrition_rate"] is None


def test_no_rows_before_the_first_wave(spark):
    assert _mart(spark, "2026-01-08") == {}
    early = _mart(spark, "2026-01-12")  # wave 1 running: S1 and S2a so far
    assert {k[3] for k in early} == {1}


def _write_silver(spark: SparkSession, root: str) -> None:
    for name, df in (
        ("silver_survey_responses", _responses(spark)),
        ("silver_survey_answers", _answers(spark)),
        ("silver_employees_scd2", _employees(spark)),
    ):
        df.write.format("delta").mode("overwrite").save(join_path(root, "silver", name))


def test_run_writes_mart_and_gold_audit_idempotently(spark, tmp_path: Path):
    root = str(tmp_path / "lakehouse")
    _write_silver(spark, root)

    first = run(spark, BATCH, lakehouse_root=root, run_id="r1")
    second = run(spark, BATCH, lakehouse_root=root, run_id="r2")
    assert first == second == {"rows": 5, "waves": 2, "respondents": 5, "leavers": 3}

    mart = spark.read.format("delta").load(join_path(root, "gold", "gold_hr_enps_analytics"))
    assert mart.count() == 5 and "_leavers_without_churn_type" not in mart.columns
    audit = spark.read.format("delta").load(join_path(root, "dq", "dq_audit_results"))
    gold = audit.filter("layer = 'gold' AND table_name = 'gold_hr_enps_analytics'")
    assert gold.filter("run_id <> 'r2'").count() == 0
    statuses = {r["check_name"]: r["status"] for r in gold.collect()}
    assert statuses["reconciliation_no_silent_loss"] == "PASS"
    assert statuses["unique_department_seniority_level_work_mode_survey_wave"] == "PASS"
    assert statuses["range_enps_score"] == "PASS"
    assert statuses["enps_categories_add_up"] == "PASS"
    assert statuses["repeated_response_per_employee_wave"] == "WARN"  # S2a / S2b
    assert statuses["respondent_without_employee_version"] == "WARN"  # X9
    assert statuses["leaver_without_churn_type"] == "PASS"
    assert "FAIL" not in statuses.values()


def test_run_on_lakehouse_without_silver_tables_builds_empty_mart(spark, tmp_path: Path):
    root = str(tmp_path / "lakehouse")
    counts = run(spark, "2026-08-01", lakehouse_root=root, run_id="r0")
    assert counts == {"rows": 0, "waves": 0, "respondents": 0, "leavers": 0}
    mart = spark.read.format("delta").load(join_path(root, "gold", "gold_hr_enps_analytics"))
    assert mart.count() == 0 and set(OUTPUT_COLUMNS) <= set(mart.columns)
    audit = spark.read.format("delta").load(join_path(root, "dq", "dq_audit_results"))
    assert {r["status"] for r in audit.filter("layer = 'gold'").collect()} == {"PASS"}
