"""Gold mart `gold_hr_enps_analytics`: eNPS, Q02-Q10 drivers and attrition per segment and wave.

Grain `(department, seniority_level, work_mode, survey_wave)` (`docs/STUDENT_ASSIGNMENT.md`
§4.2.C.4). The rows of one wave cover every segment that had respondents or active employees
when the wave started.

Inputs (Silver, all `_batch_date <= batch_date`):
- `silver_survey_responses`: valid responses (`enps_score` 0-10, `survey_wave`, `submitted_date`);
- `silver_survey_answers`: valid answers (scores within the question's scale) of Q02-Q10;
- `silver_employees_scd2`: closed intervals `[valid_from, valid_to]`, read as known on
  `batch_date` (`hr_common.scd2_as_of`).

Metric definitions (also in `docs/architecture.md` §6.6):
- **Segment (point-in-time):** `department`, `seniority_level`, `work_mode` of the SCD2 version
  valid on the date that matters: `submitted_date` for respondents, the wave's first day for
  the attrition cohort. Never the current row. A respondent without a version on that day is
  shown as `Unknown` (WARN check).
- **Respondent:** one valid response per `(emp_id, survey_wave)`; if an employee answered twice
  in a wave, the latest submission counts (WARN check, counted in the reconciliation).
- `enps_score` = (promoters - detractors) / respondents x 100, with promoters Q01 in 9-10,
  passives 7-8, detractors 0-6 (`docs/SANITY_CHECKS.md` §2.1). NULL without respondents.
  `promoter_count`, `passive_count`, `detractor_count` are stored so a filtered view can
  recompute the score from sums (eNPS values must never be averaged).
- `avg_qXX_<driver>` = mean `numeric_score` of the valid answers of the segment's respondents;
  `answers_qXX_<driver>` = number of those answers (weights for re-aggregation).
- **Attrition (headcount based, one quarter after the wave starts):**
  - `headcount` = employees active on the wave's first day (`is_active`, `hire_date <= d`,
    `d < termination_date`);
  - `voluntary_leavers` / `involuntary_leavers` = those of them whose `termination_date` lies in
    `[wave start, wave start + 3 months)` and is known on `batch_date`;
  - `voluntary_attrition_rate` / `involuntary_attrition_rate` = leavers / headcount x 100 (%),
    NULL when the headcount is 0;
  - `attrition_window_end` = last day counted (the quarter is cut at `batch_date`),
    `attrition_window_complete` = the whole quarter has been observed.
- Only waves that started on or before `batch_date` appear. Before 2026-01-09 the mart is empty;
  in the holdout (no new survey data) waves 1 and 2 stay and the job never fails.

Idempotent: the mart is rebuilt from Silver on every run and overwritten.
"""

from __future__ import annotations

import argparse
import uuid
from functools import reduce

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.checks import (
    check_ratio_threshold,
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
    SEGMENT_COLUMNS,
    UNKNOWN,
    active_versions_on,
    driver_column,
    latest_terminations,
    read_silver,
    scd2_as_of,
)
from spark_jobs.silver.transform_surveys import SURVEY_WAVES

TABLE_NAME = "gold_hr_enps_analytics"
ATTRITION_HORIZON_MONTHS = 3
GRAIN = (*SEGMENT_COLUMNS, "survey_wave")
AVG_COLUMNS = tuple(driver_column("avg", q, d) for q, d in DRIVERS)
COUNT_COLUMNS = tuple(driver_column("answers", q, d) for q, d in DRIVERS)
OUTPUT_COLUMNS = (
    *GRAIN,
    "wave_start_date",
    "respondent_count",
    "promoter_count",
    "passive_count",
    "detractor_count",
    "enps_score",
    "avg_enps_rating",
    *AVG_COLUMNS,
    *COUNT_COLUMNS,
    "headcount",
    "voluntary_leavers",
    "involuntary_leavers",
    "voluntary_attrition_rate",
    "involuntary_attrition_rate",
    "attrition_window_end",
    "attrition_window_complete",
)


def started_waves(spark: SparkSession, batch_date: str) -> DataFrame:
    """`(survey_wave, wave_start_date, attrition_window_end, attrition_window_complete)`."""
    rows = [(w, start) for w, start, _ in SURVEY_WAVES]
    cut = F.to_date(F.lit(batch_date))
    quarter_end = F.date_sub(F.add_months(F.col("wave_start_date"), ATTRITION_HORIZON_MONTHS), 1)
    return (
        spark.createDataFrame(rows, "survey_wave int, wave_start_date date")
        .filter(F.col("wave_start_date") <= cut)
        .withColumn("attrition_window_end", F.least(quarter_end, cut))
        .withColumn("attrition_window_complete", quarter_end <= cut)
    )


def _segment(prefix: str) -> list[Column]:
    return [F.col(f"{prefix}.{c}").alias(c) for c in SEGMENT_COLUMNS]


def _fill_unknown(df: DataFrame) -> DataFrame:
    return df.fillna(UNKNOWN, subset=list(SEGMENT_COLUMNS))


def select_respondents(responses: DataFrame, waves: DataFrame) -> DataFrame:
    """Latest valid response per `(emp_id, survey_wave)` of the started waves."""
    by_emp_wave = Window.partitionBy("emp_id", "survey_wave").orderBy(
        F.col("submitted_at").desc_nulls_last(), F.col("survey_id").desc()
    )
    in_scope = responses.join(F.broadcast(waves.select("survey_wave")), "survey_wave", "inner")
    return (
        in_scope.withColumn("_rn", F.row_number().over(by_emp_wave))
        .filter(F.col("_rn") == 1)
        .select("survey_id", "emp_id", "survey_wave", "submitted_date", "enps_score")
    )


def attach_segment(respondents: DataFrame, employees_scd2: DataFrame) -> DataFrame:
    """Segment of the SCD2 version valid on `submitted_date` (NULL if there is none)."""
    r = respondents.alias("r")
    e = employees_scd2.select("emp_id", "valid_from", "valid_to", *SEGMENT_COLUMNS).alias("e")
    joined = r.join(
        e,
        (F.col("r.emp_id") == F.col("e.emp_id"))
        & F.col("r.submitted_date").between(F.col("e.valid_from"), F.col("e.valid_to")),
        "left",
    )
    return joined.select("r.*", *_segment("e"))


def survey_metrics(respondents: DataFrame, answers: DataFrame) -> DataFrame:
    """eNPS counts and Q02-Q10 driver averages per segment and wave."""
    score = F.col("enps_score")
    enps = respondents.groupBy(*GRAIN).agg(
        F.count(F.lit(1)).cast("long").alias("respondent_count"),
        F.sum(F.when(score >= 9, 1).otherwise(0)).cast("long").alias("promoter_count"),
        F.sum(F.when(score.between(7, 8), 1).otherwise(0)).cast("long").alias("passive_count"),
        F.sum(F.when(score <= 6, 1).otherwise(0)).cast("long").alias("detractor_count"),
        F.round(F.avg(score), 2).alias("avg_enps_rating"),
    )
    driver_ids = [q for q, _ in DRIVERS]
    scored = answers.filter(F.col("question_id").isin(driver_ids)).select(
        "survey_id", "question_id", "numeric_score"
    )
    per_answer = scored.join(respondents.select("survey_id", *GRAIN), "survey_id", "inner")
    aggs = []
    for question_id, dimension in DRIVERS:
        value = F.when(F.col("question_id") == question_id, F.col("numeric_score"))
        aggs.append(F.round(F.avg(value), 3).alias(driver_column("avg", question_id, dimension)))
        aggs.append(
            F.count(value).cast("long").alias(driver_column("answers", question_id, dimension))
        )
    drivers = per_answer.groupBy(*GRAIN).agg(*aggs)
    return enps.join(drivers, list(GRAIN), "left").fillna(0, subset=list(COUNT_COLUMNS))


def attrition_metrics(employees_scd2: DataFrame, waves: DataFrame, batch_date: str) -> DataFrame:
    """Headcount on the wave's first day and leavers within the following quarter."""
    versions = employees_scd2.alias("v").crossJoin(F.broadcast(waves.alias("w")))
    cohort = active_versions_on(versions, F.col("w.wave_start_date")).select(
        "v.emp_id", *_segment("v"), "w.survey_wave", "w.attrition_window_end"
    )
    terminations = latest_terminations(employees_scd2, batch_date)
    left = cohort.join(terminations, "emp_id", "left")
    in_window = F.col("termination_date") <= F.col("attrition_window_end")
    churn = F.lower(F.col("churn_type"))
    known_type = F.coalesce(churn.isin("voluntary", "involuntary"), F.lit(False))
    return (
        _fill_unknown(left)
        .groupBy(*GRAIN)
        .agg(
            F.count(F.lit(1)).cast("long").alias("headcount"),
            F.sum(F.when(in_window & (churn == "voluntary"), 1).otherwise(0))
            .cast("long")
            .alias("voluntary_leavers"),
            F.sum(F.when(in_window & (churn == "involuntary"), 1).otherwise(0))
            .cast("long")
            .alias("involuntary_leavers"),
            F.sum(F.when(in_window & ~known_type, 1).otherwise(0))
            .cast("long")
            .alias("_leavers_without_churn_type"),
        )
    )


def _rate(numerator: str, denominator: str) -> Column:
    return F.when(F.col(denominator) > 0, F.round(F.col(numerator) / F.col(denominator) * 100, 2))


def build_hr_enps_analytics(
    spark: SparkSession,
    responses: DataFrame,
    answers: DataFrame,
    employees_scd2: DataFrame,
    batch_date: str,
) -> DataFrame:
    """Pure DataFrame logic of the mart (unit-testable without Delta).

    The result also carries `_leavers_without_churn_type` for the DQ check; `run` drops it.
    """
    known = scd2_as_of(employees_scd2, batch_date)
    waves = started_waves(spark, batch_date)
    respondents = _fill_unknown(attach_segment(select_respondents(responses, waves), known))
    survey = survey_metrics(respondents, answers)
    attrition = attrition_metrics(known, waves, batch_date)

    long_zero = [
        "respondent_count",
        "promoter_count",
        "passive_count",
        "detractor_count",
        *COUNT_COLUMNS,
        "headcount",
        "voluntary_leavers",
        "involuntary_leavers",
        "_leavers_without_churn_type",
    ]
    mart = (
        survey.join(attrition, list(GRAIN), "full")
        .join(F.broadcast(waves), "survey_wave", "inner")
        .fillna(0, subset=long_zero)
        .withColumn(
            "enps_score",
            F.when(
                F.col("respondent_count") > 0,
                F.round(
                    (F.col("promoter_count") - F.col("detractor_count"))
                    / F.col("respondent_count")
                    * 100,
                    2,
                ),
            ),
        )
        .withColumn("voluntary_attrition_rate", _rate("voluntary_leavers", "headcount"))
        .withColumn("involuntary_attrition_rate", _rate("involuntary_leavers", "headcount"))
    )
    return mart.select(*OUTPUT_COLUMNS, "_leavers_without_churn_type")


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Rebuild `gold/gold_hr_enps_analytics` as of `batch_date` + Gold DQ."""
    root = get_lakehouse_root(lakehouse_root)
    run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"

    responses = read_silver(spark, root, "silver_survey_responses", batch_date).cache()
    answers = read_silver(spark, root, "silver_survey_answers", batch_date)
    employees = read_silver(spark, root, "silver_employees_scd2", batch_date).cache()

    # population checks on the inputs (before aggregation)
    waves = started_waves(spark, batch_date)
    in_scope = responses.join(F.broadcast(waves.select("survey_wave")), "survey_wave", "inner")
    source_responses = in_scope.count()
    respondents = attach_segment(
        select_respondents(responses, waves), scd2_as_of(employees, batch_date)
    ).cache()
    respondent_rows = respondents.count()

    mart = build_hr_enps_analytics(spark, responses, answers, employees, batch_date).cache()
    target = join_path(root, "gold", TABLE_NAME)
    (
        mart.drop("_leavers_without_churn_type")
        .withColumn("_gold_updated_at", F.current_timestamp())
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(target)
    )
    leavers_without_type = int(
        mart.agg(F.coalesce(F.sum("_leavers_without_churn_type"), F.lit(0))).first()[0]
    )

    stored = spark.read.format("delta").load(target).cache()
    sums = stored.agg(
        F.coalesce(F.sum("respondent_count"), F.lit(0)).alias("respondents"),
        F.coalesce(F.sum("voluntary_leavers") + F.sum("involuntary_leavers"), F.lit(0)).alias(
            "leavers"
        ),
    ).first()
    stored_respondents = int(sums["respondents"])
    ctx = {"run_id": run_id, "batch_date": batch_date, "layer": "gold", "table_name": TABLE_NAME}
    out_of_scale = reduce(
        lambda acc, c: acc | (F.col(c) < DRIVER_MIN) | (F.col(c) > DRIVER_MAX),
        AVG_COLUMNS,
        F.lit(False),
    )
    results = [
        # hard
        check_not_null(stored, "survey_wave", **ctx),
        check_unique_key(stored, list(GRAIN), **ctx),
        check_value_range(stored, "enps_score", min_value=-100.0, max_value=100.0, **ctx),
        check_value_range(
            stored, "voluntary_attrition_rate", min_value=0.0, max_value=100.0, **ctx
        ),
        check_value_range(
            stored, "involuntary_attrition_rate", min_value=0.0, max_value=100.0, **ctx
        ),
        check_row_condition(
            stored,
            "promoter_count + passive_count + detractor_count <> respondent_count",
            check_name="enps_categories_add_up",
            severity="ERROR",
            **ctx,
        ),
        check_row_condition(
            stored,
            out_of_scale,
            check_name="driver_avg_within_scale",
            severity="ERROR",
            **ctx,
        ),
        # every valid response of a started wave is a respondent or a repeated answer
        check_reconciliation(
            source_responses,
            stored_respondents,
            0,
            source_responses - respondent_rows,
            **ctx,
        ),
        # soft
        check_ratio_threshold(
            source_responses - respondent_rows,
            source_responses,
            check_name="repeated_response_per_employee_wave",
            max_ratio=0.0,
            **ctx,
        ),
        check_row_condition(
            respondents,
            "department IS NULL",
            check_name="respondent_without_employee_version",
            **ctx,
        ),
        check_ratio_threshold(
            leavers_without_type,
            int(sums["leavers"]) + leavers_without_type,
            check_name="leaver_without_churn_type",
            max_ratio=0.0,
            **ctx,
        ),
    ]
    write_audit_results(spark, results, join_path(root, "dq", "dq_audit_results"))

    counts = {
        "rows": stored.count(),
        "waves": stored.select("survey_wave").distinct().count(),
        "respondents": stored_respondents,
        "leavers": int(sums["leavers"]),
    }
    for df in (responses, employees, respondents, mart, stored):
        df.unpersist()
    enforce_dq_gate(results)
    return counts


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_hr_enps_analytics.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = get_spark_session("gold-hr-enps-analytics")
    try:
        counts = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        summary = ", ".join(f"{k}={v}" for k, v in counts.items())
        print(f"[gold] {TABLE_NAME} batch_date={args.batch_date}: {summary}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
