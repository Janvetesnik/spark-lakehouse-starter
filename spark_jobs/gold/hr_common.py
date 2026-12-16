"""Shared helpers of the HR Gold marts (`gold_hr_enps_analytics`, `gold_employee_churn_features`).

- `read_silver`: a missing Silver table reads as an empty frame with a minimal schema, so the
  marts also build (empty) on a fresh lakehouse, before the first pulse wave and in the holdout.
- `scd2_as_of`: the `silver_employees_scd2` history exactly as it was known on a given day.
- `active_versions_on`: the SCD2 version of every employee who was active on a given day.
- `latest_terminations`: termination date and churn type known up to a given day.
"""

from __future__ import annotations

from datetime import date

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from spark_jobs.common.spark_session import join_path

OPEN_END = date(9999, 12, 31)
UNKNOWN = "Unknown"
SEGMENT_COLUMNS = ("department", "seniority_level", "work_mode")

# Q02-Q10 Likert drivers (1-5) of `survey_questions` (assignment §3.3); Q01 is the eNPS question.
DRIVERS: tuple[tuple[str, str], ...] = (
    ("Q02", "work_life_balance"),
    ("Q03", "compensation_fairness"),
    ("Q04", "manager_support"),
    ("Q05", "career_growth"),
    ("Q06", "role_clarity"),
    ("Q07", "team_collaboration"),
    ("Q08", "tools_and_processes"),
    ("Q09", "leadership_vision"),
    ("Q10", "recognition"),
)
DRIVER_MIN, DRIVER_MAX = 1, 5
ENPS_MIN, ENPS_MAX = 0, 10

EMPTY_INPUT_SCHEMAS: dict[str, T.StructType] = {
    "silver_employees_scd2": T.StructType(
        [
            T.StructField("emp_id", T.StringType()),
            T.StructField("valid_from", T.DateType()),
            T.StructField("valid_to", T.DateType()),
            T.StructField("department", T.StringType()),
            T.StructField("seniority_level", T.StringType()),
            T.StructField("work_mode", T.StringType()),
            T.StructField("hourly_rate_eur", T.DoubleType()),
            T.StructField("is_active", T.BooleanType()),
            T.StructField("hire_date", T.DateType()),
            T.StructField("last_promotion_date", T.DateType()),
            T.StructField("termination_date", T.DateType()),
            T.StructField("churn_type", T.StringType()),
            T.StructField("distance_km", T.DoubleType()),
            T.StructField("manager_id", T.StringType()),
            T.StructField("first_snapshot_date", T.DateType()),
        ]
    ),
    "silver_survey_responses": T.StructType(
        [
            T.StructField("survey_id", T.StringType()),
            T.StructField("emp_id", T.StringType()),
            T.StructField("submitted_at", T.TimestampType()),
            T.StructField("submitted_date", T.DateType()),
            T.StructField("survey_wave", T.IntegerType()),
            T.StructField("enps_score", T.IntegerType()),
            T.StructField("_batch_date", T.DateType()),
        ]
    ),
    "silver_survey_answers": T.StructType(
        [
            T.StructField("survey_id", T.StringType()),
            T.StructField("emp_id", T.StringType()),
            T.StructField("question_id", T.StringType()),
            T.StructField("numeric_score", T.IntegerType()),
            T.StructField("survey_wave", T.IntegerType()),
            T.StructField("submitted_date", T.DateType()),
            T.StructField("_batch_date", T.DateType()),
        ]
    ),
    "silver_timesheets": T.StructType(
        [
            T.StructField("ts_id", T.StringType()),
            T.StructField("emp_id", T.StringType()),
            T.StructField("work_date", T.DateType()),
            T.StructField("hours", T.DoubleType()),
            T.StructField("_batch_date", T.DateType()),
        ]
    ),
}


def driver_column(prefix: str, question_id: str, dimension: str) -> str:
    """Column name of a driver metric, e.g. `avg_q02_work_life_balance`."""
    return f"{prefix}_{question_id.lower()}_{dimension}"


def read_silver(spark: SparkSession, root: str, table: str, batch_date: str) -> DataFrame:
    """Silver table restricted to `_batch_date <= batch_date` (SCD2: the whole table)."""
    path = join_path(root, "silver", table)
    if not DeltaTable.isDeltaTable(spark, path):
        return spark.createDataFrame([], EMPTY_INPUT_SCHEMAS[table])
    df = spark.read.format("delta").load(path)
    if "_batch_date" in df.columns and table != "silver_employees_scd2":
        df = df.filter(F.col("_batch_date") <= F.to_date(F.lit(batch_date)))
    return df


def scd2_as_of(employees_scd2: DataFrame, as_of: str) -> DataFrame:
    """The SCD2 history as it was known on `as_of`.

    `silver_employees_scd2` is rebuilt for the latest processed day. When an older day is
    re-run (backfill) or a feature snapshot is cut in the past, versions first observed after
    `as_of` must not be used. They are dropped and `valid_to` / `is_current` are derived again
    from the remaining versions, exactly as `build_scd2` would have done on `as_of`:
    `valid_to` = day before the next version, the last known version is open-ended.
    """
    cut = F.to_date(F.lit(as_of))
    observed = (
        F.col("first_snapshot_date")
        if "first_snapshot_date" in employees_scd2.columns
        else F.col("valid_from")
    )
    by_emp = Window.partitionBy("emp_id").orderBy("valid_from")
    next_from = F.lead("valid_from").over(by_emp)
    return (
        employees_scd2.filter(observed <= cut)
        .withColumn("valid_to", F.coalesce(F.date_sub(next_from, 1), F.lit(OPEN_END)))
        .withColumn("is_current", next_from.isNull())
    )


def _active_on(day: Column) -> Column:
    """The version is valid on `day` and the employee is employed on that day."""
    return (
        day.between(F.col("valid_from"), F.col("valid_to"))
        & F.coalesce(F.col("is_active"), F.lit(False))
        & (F.col("hire_date").isNull() | (F.col("hire_date") <= day))
        & (F.col("termination_date").isNull() | (day < F.col("termination_date")))
    )


def active_versions_on(employees_scd2: DataFrame, day: str | Column) -> DataFrame:
    """One row per employee active on `day`: the SCD2 version valid on that day."""
    d = F.to_date(F.lit(day)) if isinstance(day, str) else day
    return employees_scd2.filter(_active_on(d))


def latest_terminations(employees_scd2: DataFrame, as_of: str) -> DataFrame:
    """`(emp_id, termination_date, churn_type)` known on `as_of` (latest version with a date)."""
    cut = F.to_date(F.lit(as_of))
    by_emp = Window.partitionBy("emp_id").orderBy(F.col("valid_from").desc())
    return (
        scd2_as_of(employees_scd2, as_of)
        .filter(F.col("termination_date").isNotNull() & (F.col("termination_date") <= cut))
        .withColumn("_rn", F.row_number().over(by_emp))
        .filter(F.col("_rn") == 1)
        .select("emp_id", "termination_date", "churn_type")
    )
