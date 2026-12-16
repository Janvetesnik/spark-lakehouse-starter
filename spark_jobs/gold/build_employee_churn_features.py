"""Gold point-in-time ML feature table `gold_employee_churn_features`.

Grain `emp_id` (`docs/STUDENT_ASSIGNMENT.md` §4.2.C.5): one row per employee who was active on
the feature cut-off **Day 17 = 2026-01-17**, the day after Pulse Wave 1 (2026-01-09..16) ended.

Leak-free by construction (every feature uses only data known on the cut-off):
- employee attributes come from `silver_employees_scd2` as known on the cut-off
  (`hr_common.scd2_as_of`: versions first observed after 2026-01-17 are ignored);
- timesheets: valid `silver_timesheets` rows with `work_date <= cut-off` AND
  `_batch_date <= cut-off` (a late delivery after the cut-off is not used);
- survey: the employee's latest valid Wave 1 response (`submitted_date <= cut-off`,
  `_batch_date <= cut-off`) and its valid Q02-Q10 answers;
- `feature_max_source_date` = the newest source date behind the row's features. The hard DQ
  check `features_leak_free` fails the job if it is after `features_as_of`.

Features:
- `compa_ratio` = `hourly_rate_eur` / median `hourly_rate_eur` of the employee's
  `(department, seniority_level)` peers active on the cut-off (`docs/SANITY_CHECKS.md` §2.4);
- `tenure_years` (since `hire_date`), `has_been_promoted`, `months_since_promotion` (since
  `last_promotion_date`, or since hire if never promoted), `work_mode`, `distance_km`,
  `manager_id`, plus `department`, `seniority_level`, `hourly_rate_eur` as context;
- early timesheet behaviour (2026-01-01 .. cut-off, hours summed per day first):
  `early_days_worked`, `early_total_hours`, `early_avg_daily_hours` (per worked day),
  `early_overtime_days` (> 8 h), `early_weekend_days`, `early_weekend_hours`; 0 without hours;
- Wave 1: `wave1_responded` (0/1), `wave1_enps_score` (Q01) and `wave1_qXX_<driver>`
  (NULL if the employee did not answer or the answer was quarantined).

Label columns (future information by definition; never use them as features):
- `churned_within_quarter` (0/1) = the employee's `termination_date` lies in
  `(cut-off, cut-off + 3 months]` = 2026-01-18 .. 2026-04-17, as known on `batch_date`;
- `label_churn_type` (`voluntary` / `involuntary`) of that termination;
- `label_termination_date`: termination known on `batch_date`, at any date after the cut-off
  (allows out-of-time labels, e.g. churn in the 70-day holdout);
- `label_window_end` = last day observed for the label, `label_window_complete` = the whole
  quarter has been observed (from batch date 2026-04-17).

Before the cut-off the snapshot does not exist yet: the job writes an empty table.
Idempotent: the table is rebuilt from Silver on every run and overwritten.
"""

from __future__ import annotations

import argparse
import uuid
from datetime import date
from functools import reduce

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.checks import (
    check_accepted_values,
    check_reconciliation,
    check_row_condition,
    check_unique_key,
    check_value_range,
)
from dq.framework import check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path
from spark_jobs.gold.hr_common import (
    DRIVER_MAX,
    DRIVER_MIN,
    DRIVERS,
    ENPS_MAX,
    ENPS_MIN,
    active_versions_on,
    driver_column,
    latest_terminations,
    read_silver,
    scd2_as_of,
)

TABLE_NAME = "gold_employee_churn_features"
FEATURE_CUTOFF = date(2026, 1, 17)  # Day 17 (2026-01-01 = Day 1), day after Wave 1 ends
FEATURE_WAVE = 1
LABEL_HORIZON_MONTHS = 3
OVERTIME_HOURS_PER_DAY = 8.0

WAVE1_DRIVER_COLUMNS = tuple(driver_column("wave1", q, d) for q, d in DRIVERS)
FEATURE_COLUMNS = (
    "department",
    "seniority_level",
    "hourly_rate_eur",
    "peer_median_rate_eur",
    "compa_ratio",
    "tenure_years",
    "has_been_promoted",
    "months_since_promotion",
    "work_mode",
    "distance_km",
    "manager_id",
    "early_days_worked",
    "early_total_hours",
    "early_avg_daily_hours",
    "early_overtime_days",
    "early_weekend_days",
    "early_weekend_hours",
    "wave1_responded",
    "wave1_enps_score",
    *WAVE1_DRIVER_COLUMNS,
)
LABEL_COLUMNS = (
    "churned_within_quarter",
    "label_churn_type",
    "label_termination_date",
    "label_window_end",
    "label_window_complete",
)
OUTPUT_COLUMNS = (
    "emp_id",
    "features_as_of",
    *FEATURE_COLUMNS,
    "feature_max_source_date",
    *LABEL_COLUMNS,
)
TIMESHEET_ZERO = (
    "early_days_worked",
    "early_total_hours",
    "early_avg_daily_hours",
    "early_overtime_days",
    "early_weekend_days",
    "early_weekend_hours",
)


def population(employees_scd2: DataFrame, cutoff: str) -> DataFrame:
    """Employees active on the cut-off with their attributes as known on that day."""
    return active_versions_on(scd2_as_of(employees_scd2, cutoff), cutoff)


def profile_features(active: DataFrame, cutoff: str) -> DataFrame:
    """Compensation, tenure and promotion features (one row per employee)."""
    cut = F.to_date(F.lit(cutoff))
    peers = Window.partitionBy("department", "seniority_level")
    median = F.percentile(F.col("hourly_rate_eur"), F.lit(0.5)).over(peers)
    promoted = F.col("last_promotion_date").isNotNull()
    since = F.coalesce(F.col("last_promotion_date"), F.col("hire_date"))
    return active.select(
        "emp_id",
        "department",
        "seniority_level",
        "hourly_rate_eur",
        F.round(median, 2).alias("peer_median_rate_eur"),
        F.when(median > 0, F.round(F.col("hourly_rate_eur") / median, 4)).alias("compa_ratio"),
        F.round(F.months_between(cut, F.col("hire_date")) / 12, 2).alias("tenure_years"),
        promoted.alias("has_been_promoted"),
        F.round(F.months_between(cut, since), 1).alias("months_since_promotion"),
        "work_mode",
        "distance_km",
        "manager_id",
        F.coalesce(F.col("first_snapshot_date"), F.col("valid_from")).alias("_profile_source"),
    )


def timesheet_features(timesheets: DataFrame, cutoff: str) -> DataFrame:
    """Early working pattern from valid timesheets known on the cut-off."""
    cut = F.to_date(F.lit(cutoff))
    known = timesheets.filter((F.col("work_date") <= cut) & (F.col("_batch_date") <= cut))
    days = known.groupBy("emp_id", "work_date").agg(
        F.sum("hours").alias("day_hours"), F.max("_batch_date").alias("_delivered")
    )
    weekend = F.dayofweek("work_date").isin(1, 7)  # 1 = Sunday, 7 = Saturday
    return days.groupBy("emp_id").agg(
        F.count(F.lit(1)).cast("long").alias("early_days_worked"),
        F.round(F.sum("day_hours"), 2).alias("early_total_hours"),
        F.round(F.sum("day_hours") / F.count(F.lit(1)), 2).alias("early_avg_daily_hours"),
        F.count(F.when(F.col("day_hours") > OVERTIME_HOURS_PER_DAY, 1))
        .cast("long")
        .alias("early_overtime_days"),
        F.count(F.when(weekend, 1)).cast("long").alias("early_weekend_days"),
        F.round(F.coalesce(F.sum(F.when(weekend, F.col("day_hours"))), F.lit(0.0)), 2).alias(
            "early_weekend_hours"
        ),
        F.greatest(F.max("work_date"), F.max("_delivered")).alias("_timesheet_source"),
    )


def survey_features(responses: DataFrame, answers: DataFrame, cutoff: str) -> DataFrame:
    """Latest valid Wave 1 response per employee known on the cut-off, Q01 + Q02-Q10."""
    cut = F.to_date(F.lit(cutoff))
    by_emp = Window.partitionBy("emp_id").orderBy(
        F.col("submitted_at").desc_nulls_last(), F.col("survey_id").desc()
    )
    latest = (
        responses.filter(
            (F.col("survey_wave") == FEATURE_WAVE)
            & (F.col("submitted_date") <= cut)
            & (F.col("_batch_date") <= cut)
        )
        .withColumn("_rn", F.row_number().over(by_emp))
        .filter(F.col("_rn") == 1)
        .select(
            "survey_id",
            "emp_id",
            F.col("enps_score").alias("wave1_enps_score"),
            F.greatest(F.col("submitted_date"), F.col("_batch_date")).alias("_survey_source"),
        )
    )
    driver_ids = [q for q, _ in DRIVERS]
    scores = (
        answers.filter(F.col("question_id").isin(driver_ids) & (F.col("_batch_date") <= cut))
        .join(latest.select("survey_id"), "survey_id", "inner")
        .groupBy("survey_id")
        .agg(
            *[
                F.max(F.when(F.col("question_id") == q, F.col("numeric_score"))).alias(
                    driver_column("wave1", q, d)
                )
                for q, d in DRIVERS
            ]
        )
    )
    return (
        latest.join(scores, "survey_id", "left")
        .withColumn("wave1_responded", F.lit(1))
        .drop("survey_id")
    )


def churn_labels(employees_scd2: DataFrame, cutoff: str, batch_date: str) -> DataFrame:
    """Termination known on `batch_date` and the quarter label relative to the cut-off."""
    cut = F.to_date(F.lit(cutoff))
    horizon_end = F.add_months(cut, LABEL_HORIZON_MONTHS)
    in_quarter = (F.col("termination_date") > cut) & (F.col("termination_date") <= horizon_end)
    return latest_terminations(employees_scd2, batch_date).select(
        "emp_id",
        F.when(in_quarter, F.lower(F.col("churn_type"))).alias("label_churn_type"),
        F.when(F.col("termination_date") > cut, F.col("termination_date")).alias(
            "label_termination_date"
        ),
        in_quarter.alias("_in_quarter"),
    )


def build_employee_churn_features(
    responses: DataFrame,
    answers: DataFrame,
    timesheets: DataFrame,
    employees_scd2: DataFrame,
    batch_date: str,
    cutoff: date = FEATURE_CUTOFF,
) -> DataFrame:
    """Pure DataFrame logic of the feature table (unit-testable without Delta)."""
    cut_str = cutoff.isoformat()
    snapshot_exists = date.fromisoformat(batch_date) >= cutoff
    active = population(employees_scd2, cut_str).filter(F.lit(snapshot_exists))
    horizon_end = F.add_months(F.to_date(F.lit(cut_str)), LABEL_HORIZON_MONTHS)
    batch = F.to_date(F.lit(batch_date))

    table = (
        profile_features(active, cut_str)
        .join(timesheet_features(timesheets, cut_str), "emp_id", "left")
        .join(survey_features(responses, answers, cut_str), "emp_id", "left")
        .join(churn_labels(employees_scd2, cut_str, batch_date), "emp_id", "left")
        .fillna(0, subset=list(TIMESHEET_ZERO))
        .fillna(0, subset=["wave1_responded"])
        .withColumn("features_as_of", F.to_date(F.lit(cut_str)))
        .withColumn(
            "feature_max_source_date",
            F.greatest("_profile_source", "_timesheet_source", "_survey_source"),
        )
        .withColumn(
            "churned_within_quarter",
            F.when(F.coalesce(F.col("_in_quarter"), F.lit(False)), 1).otherwise(0),
        )
        .withColumn("label_window_end", F.least(horizon_end, batch))
        .withColumn("label_window_complete", horizon_end <= batch)
    )
    casts = {
        "wave1_responded": "int",
        "churned_within_quarter": "int",
        "early_total_hours": "double",
        "early_avg_daily_hours": "double",
        "early_weekend_hours": "double",
    }
    return table.select(
        *[F.col(c).cast(casts[c]).alias(c) if c in casts else F.col(c) for c in OUTPUT_COLUMNS]
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Rebuild `gold/gold_employee_churn_features` as of `batch_date` + Gold DQ."""
    root = get_lakehouse_root(lakehouse_root)
    run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"

    employees = read_silver(spark, root, "silver_employees_scd2", batch_date).cache()
    responses = read_silver(spark, root, "silver_survey_responses", batch_date)
    answers = read_silver(spark, root, "silver_survey_answers", batch_date)
    timesheets = read_silver(spark, root, "silver_timesheets", batch_date)

    snapshot_exists = date.fromisoformat(batch_date) >= FEATURE_CUTOFF
    source_population = (
        population(employees, FEATURE_CUTOFF.isoformat()).count() if snapshot_exists else 0
    )

    table = build_employee_churn_features(responses, answers, timesheets, employees, batch_date)
    target = join_path(root, "gold", TABLE_NAME)
    (
        table.withColumn("_gold_updated_at", F.current_timestamp())
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(target)
    )

    stored = spark.read.format("delta").load(target).cache()
    stored_count = stored.count()
    ctx = {"run_id": run_id, "batch_date": batch_date, "layer": "gold", "table_name": TABLE_NAME}
    driver_out_of_scale = reduce(
        lambda acc, c: acc | (F.col(c) < DRIVER_MIN) | (F.col(c) > DRIVER_MAX),
        WAVE1_DRIVER_COLUMNS,
        F.lit(False),
    )
    results = [
        # hard
        check_not_null(stored, "emp_id", **ctx),
        check_unique_key(stored, ["emp_id"], **ctx),
        check_accepted_values(stored, "churned_within_quarter", (0, 1), allow_null=False, **ctx),
        check_row_condition(
            stored,
            "feature_max_source_date > features_as_of",
            check_name="features_leak_free",
            severity="ERROR",
            **ctx,
        ),
        check_row_condition(
            stored,
            "churned_within_quarter = 1 AND (label_termination_date IS NULL "
            "OR label_termination_date <= features_as_of)",
            check_name="label_after_cutoff",
            severity="ERROR",
            **ctx,
        ),
        # every employee active on the cut-off has exactly one feature row
        check_reconciliation(source_population, stored_count, 0, **ctx),
        check_value_range(stored, "compa_ratio", min_value=0.0, **ctx),
        check_value_range(
            stored, "wave1_enps_score", min_value=ENPS_MIN, max_value=ENPS_MAX, **ctx
        ),
        check_row_condition(
            stored,
            driver_out_of_scale,
            check_name="wave1_drivers_within_scale",
            severity="ERROR",
            **ctx,
        ),
        # soft
        check_not_null(stored, "compa_ratio", severity="WARN", **ctx),
        check_not_null(stored, "department", severity="WARN", **ctx),
    ]
    write_audit_results(spark, results, join_path(root, "dq", "dq_audit_results"))

    sums = stored.agg(
        F.coalesce(F.sum("churned_within_quarter"), F.lit(0)).alias("churned"),
        F.coalesce(F.sum("wave1_responded"), F.lit(0)).alias("responded"),
    ).first()
    counts = {
        "employees": stored_count,
        "churned_within_quarter": int(sums["churned"]),
        "wave1_respondents": int(sums["responded"]),
    }
    employees.unpersist()
    stored.unpersist()
    enforce_dq_gate(results)
    return counts


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_employee_churn_features.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = get_spark_session("gold-employee-churn-features")
    try:
        counts = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        summary = ", ".join(f"{k}={v}" for k, v in counts.items())
        print(f"[gold] {TABLE_NAME} batch_date={args.batch_date}: {summary}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
