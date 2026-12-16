"""Tests for the Gold ML feature table `gold_employee_churn_features` (Role A)."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

from pyspark.sql import SparkSession

from spark_jobs.common.spark_session import join_path
from spark_jobs.gold.build_employee_churn_features import (
    FEATURE_COLUMNS,
    OUTPUT_COLUMNS,
    build_employee_churn_features,
    run,
)

BATCH = "2026-05-01"  # label quarter 2026-01-18 .. 2026-04-17 fully observed
OPEN = date(9999, 12, 31)
SCD2_DDL = (
    "emp_id string, valid_from date, valid_to date, department string, seniority_level string, "
    "work_mode string, hourly_rate_eur double, is_active boolean, hire_date date, "
    "last_promotion_date date, termination_date date, churn_type string, distance_km double, "
    "manager_id string, first_snapshot_date date, is_current boolean"
)


def _v(emp, start, end, dept, rate, hire, promo=None, active=True, term=None, churn=None,
       seen=None, sen="Mid", mode="Remote"):  # fmt: skip
    """One SCD2 version; `seen` = first snapshot of the version (default: `start` / Day 1)."""
    first_seen = seen or max(start, date(2026, 1, 1))
    return (emp, start, end, dept, sen, mode, rate, active, hire, promo, term, churn, 12.5, "M1",
            first_seen, end == OPEN)  # fmt: skip


def _employees(spark: SparkSession):
    h1, h2, h3, h7 = date(2022, 1, 17), date(2025, 1, 17), date(2023, 1, 17), date(2024, 1, 17)
    return spark.createDataFrame(
        [
            # A1 (Data/Mid, 60 EUR): leaves voluntarily on 2026-03-01 -> label 1
            _v("A1", h1, date(2026, 2, 28), "Data", 60.0, h1, promo=date(2025, 7, 17)),
            _v("A1", date(2026, 3, 1), OPEN, "Data", 60.0, h1, date(2025, 7, 17), False,
               date(2026, 3, 1), "voluntary"),
            # A2 (Data/Mid, 80 EUR): raise to 100 after the cut-off must not leak;
            # leaves on 2026-06-10, i.e. after BATCH -> not known yet
            _v("A2", h2, date(2026, 1, 31), "Data", 80.0, h2),
            _v("A2", date(2026, 2, 1), date(2026, 6, 9), "Data", 100.0, h2),
            _v("A2", date(2026, 6, 10), OPEN, "Data", 100.0, h2, None, False, date(2026, 6, 10),
               "involuntary"),
            # A3 (Data/Mid, 100 EUR): leaves on 2026-04-30, after the label quarter -> label 0
            _v("A3", h3, date(2026, 4, 29), "Data", 100.0, h3),
            _v("A3", date(2026, 4, 30), OPEN, "Data", 100.0, h3, None, False, date(2026, 4, 30),
               "voluntary"),
            # A4 hired after the cut-off -> not in the snapshot
            _v("A4", date(2026, 1, 20), OPEN, "Sales", 90.0, date(2026, 1, 20)),
            # A5 left before the cut-off -> not in the snapshot
            _v("A5", h1, date(2026, 1, 9), "Sales", 50.0, h1),
            _v("A5", date(2026, 1, 10), OPEN, "Sales", 50.0, h1, None, False, date(2026, 1, 10),
               "voluntary"),
            # A6 first observed on 2026-01-25 (back-dated to hire) -> unknown on the cut-off
            _v("A6", date(2025, 6, 1), OPEN, "Sales", 70.0, date(2025, 6, 1),
               seen=date(2026, 1, 25)),
            # A7 (Sales/Senior): let go on the last day of the label quarter -> label 1
            _v("A7", h7, date(2026, 4, 16), "Sales", 90.0, h7, sen="Senior", mode="Onsite"),
            _v("A7", date(2026, 4, 17), OPEN, "Sales", 90.0, h7, None, False, date(2026, 4, 17),
               "involuntary", sen="Senior", mode="Onsite"),
        ],
        SCD2_DDL,
    )  # fmt: skip


def _timesheets(spark: SparkSession):
    d = date
    return spark.createDataFrame(
        [
            ("T1", "A1", d(2026, 1, 5), 6.0, d(2026, 1, 5)),  # Monday, 6 + 3 = 9 h -> overtime
            ("T2", "A1", d(2026, 1, 5), 3.0, d(2026, 1, 5)),
            ("T3", "A1", d(2026, 1, 10), 4.0, d(2026, 1, 10)),  # Saturday
            ("T4", "A1", d(2026, 1, 17), 2.0, d(2026, 1, 17)),  # Saturday = cut-off day
            ("T5", "A1", d(2026, 1, 19), 8.0, d(2026, 1, 19)),  # after the cut-off
            ("T6", "A1", d(2026, 1, 16), 8.0, d(2026, 1, 20)),  # delivered after the cut-off
            ("T7", "A2", d(2026, 1, 6), 8.0, d(2026, 1, 6)),  # exactly 8 h: no overtime
            ("T8", "A7", d(2026, 1, 7), 10.0, d(2026, 1, 7)),
        ],
        "ts_id string, emp_id string, work_date date, hours double, _batch_date date",
    )


def _responses(spark: SparkSession):
    def r(sid, emp, wave, ts, score):
        return (sid, emp, wave, ts, ts.date(), score, ts.date())

    return spark.createDataFrame(
        [
            r("R1", "A1", 1, datetime(2026, 1, 10, 9), 4),  # replaced by R1b
            r("R1b", "A1", 1, datetime(2026, 1, 14, 9), 6),
            r("R2", "A2", 1, datetime(2026, 1, 12, 9), 9),
            r("R3", "A3", 2, datetime(2026, 2, 21, 9), 10),  # Wave 2: not a feature
        ],
        "survey_id string, emp_id string, survey_wave int, submitted_at timestamp, "
        "submitted_date date, enps_score int, _batch_date date",
    )


def _answers(spark: SparkSession):
    rows = [
        ("R1", "Q02", 5, date(2026, 1, 10)),
        ("R1b", "Q02", 3, date(2026, 1, 14)), ("R1b", "Q05", 2, date(2026, 1, 14)),
        ("R2", "Q02", 4, date(2026, 1, 12)), ("R2", "Q10", 5, date(2026, 1, 12)),
        ("R3", "Q02", 1, date(2026, 2, 21)),
    ]  # fmt: skip
    return spark.createDataFrame(
        rows, "survey_id string, question_id string, numeric_score int, _batch_date date"
    )


def _table(spark: SparkSession, batch: str = BATCH) -> dict[str, dict]:
    df = build_employee_churn_features(
        _responses(spark), _answers(spark), _timesheets(spark), _employees(spark), batch
    )
    assert tuple(df.columns) == OUTPUT_COLUMNS
    return {r["emp_id"]: r.asDict() for r in df.collect()}


def test_population_is_active_on_cutoff_and_known_on_cutoff(spark):
    t = _table(spark)
    assert set(t) == {"A1", "A2", "A3", "A7"}  # not A4 (hired later), A5 (left), A6 (unseen)
    assert {r["features_as_of"] for r in t.values()} == {date(2026, 1, 17)}
    assert all(r["feature_max_source_date"] <= date(2026, 1, 17) for r in t.values())


def test_compa_ratio_tenure_and_promotion(spark):
    t = _table(spark)
    # Data/Mid peers on the cut-off: 60, 80 (not the later 100 raise), 100 -> median 80
    assert t["A2"]["hourly_rate_eur"] == 80.0
    assert (t["A1"]["compa_ratio"], t["A2"]["compa_ratio"], t["A3"]["compa_ratio"]) == (
        0.75,
        1.0,
        1.25,
    )
    assert t["A1"]["peer_median_rate_eur"] == 80.0
    assert t["A7"]["compa_ratio"] == 1.0  # only Sales/Senior employee
    assert (t["A1"]["tenure_years"], t["A2"]["tenure_years"]) == (4.0, 1.0)
    assert (t["A1"]["has_been_promoted"], t["A1"]["months_since_promotion"]) == (True, 6.0)
    assert (t["A2"]["has_been_promoted"], t["A2"]["months_since_promotion"]) == (False, 12.0)


def test_early_timesheet_features_use_only_data_known_on_cutoff(spark):
    a1 = _table(spark)["A1"]
    assert (a1["early_days_worked"], a1["early_total_hours"], a1["early_avg_daily_hours"]) == (
        3,
        15.0,
        5.0,
    )
    assert (a1["early_overtime_days"], a1["early_weekend_days"], a1["early_weekend_hours"]) == (
        1,
        2,
        6.0,
    )
    t = _table(spark)
    assert (t["A2"]["early_overtime_days"], t["A7"]["early_overtime_days"]) == (0, 1)
    a3 = t["A3"]
    assert (a3["early_days_worked"], a3["early_total_hours"], a3["early_avg_daily_hours"]) == (
        0,
        0.0,
        0.0,
    )


def test_wave1_survey_features(spark):
    t = _table(spark)
    a1 = t["A1"]  # latest Wave 1 response R1b
    assert (a1["wave1_responded"], a1["wave1_enps_score"]) == (1, 6)
    assert (a1["wave1_q02_work_life_balance"], a1["wave1_q05_career_growth"]) == (3, 2)
    assert a1["wave1_q03_compensation_fairness"] is None
    assert (t["A2"]["wave1_enps_score"], t["A2"]["wave1_q10_recognition"]) == (9, 5)
    assert (t["A3"]["wave1_responded"], t["A3"]["wave1_enps_score"]) == (0, None)


def test_churn_label_within_quarter_after_cutoff(spark):
    t = _table(spark)
    labels = {e: (r["churned_within_quarter"], r["label_churn_type"]) for e, r in t.items()}
    assert labels == {
        "A1": (1, "voluntary"),
        "A2": (0, None),
        "A3": (0, None),  # left on 2026-04-30, after the quarter
        "A7": (1, "involuntary"),  # 2026-04-17 is still inside the quarter
    }
    assert t["A3"]["label_termination_date"] == date(2026, 4, 30)
    assert t["A2"]["label_termination_date"] is None  # 2026-06-10 not known on BATCH
    assert (t["A1"]["label_window_end"], t["A1"]["label_window_complete"]) == (
        date(2026, 4, 17),
        True,
    )


def test_features_do_not_change_with_later_batch_dates(spark):
    now, later = _table(spark), _table(spark, "2026-07-01")
    for emp in now:
        assert {c: now[emp][c] for c in FEATURE_COLUMNS} == {
            c: later[emp][c] for c in FEATURE_COLUMNS
        }
    assert later["A2"]["label_termination_date"] == date(2026, 6, 10)  # labels do grow
    assert later["A2"]["churned_within_quarter"] == 0


def test_no_snapshot_before_cutoff(spark):
    assert _table(spark, "2026-01-16") == {}


def _write_silver(spark: SparkSession, root: str) -> None:
    for name, df in (
        ("silver_survey_responses", _responses(spark)),
        ("silver_survey_answers", _answers(spark)),
        ("silver_timesheets", _timesheets(spark)),
        ("silver_employees_scd2", _employees(spark)),
    ):
        df.write.format("delta").mode("overwrite").save(join_path(root, "silver", name))


def test_run_writes_table_and_gold_audit_idempotently(spark, tmp_path: Path):
    root = str(tmp_path / "lakehouse")
    _write_silver(spark, root)

    first = run(spark, BATCH, lakehouse_root=root, run_id="r1")
    second = run(spark, BATCH, lakehouse_root=root, run_id="r2")
    assert first == second == {"employees": 4, "churned_within_quarter": 2, "wave1_respondents": 2}

    table = spark.read.format("delta").load(join_path(root, "gold", "gold_employee_churn_features"))
    assert table.count() == 4
    audit = spark.read.format("delta").load(join_path(root, "dq", "dq_audit_results"))
    gold = audit.filter("layer = 'gold' AND table_name = 'gold_employee_churn_features'")
    assert gold.filter("run_id <> 'r2'").count() == 0
    statuses = {r["check_name"]: r["status"] for r in gold.collect()}
    assert statuses["features_leak_free"] == "PASS"
    assert statuses["reconciliation_no_silent_loss"] == "PASS"
    assert statuses["accepted_values_churned_within_quarter"] == "PASS"
    assert set(statuses.values()) == {"PASS"}


def test_run_on_lakehouse_without_silver_tables_builds_empty_table(spark, tmp_path: Path):
    root = str(tmp_path / "lakehouse")
    counts = run(spark, "2026-08-01", lakehouse_root=root, run_id="r0")
    assert counts == {"employees": 0, "churned_within_quarter": 0, "wave1_respondents": 0}
    table = spark.read.format("delta").load(join_path(root, "gold", "gold_employee_churn_features"))
    assert table.count() == 0 and set(OUTPUT_COLUMNS) <= set(table.columns)
    audit = spark.read.format("delta").load(join_path(root, "dq", "dq_audit_results"))
    assert {r["status"] for r in audit.filter("layer = 'gold'").collect()} == {"PASS"}
