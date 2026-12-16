"""Gold mart `gold_client_engagement`: CRM activity per client, tier, event type and day.

Grain `(client_id, client_tier, event_type, event_date)` (`docs/STUDENT_ASSIGNMENT.md` §4.2.C;
task C4 of the work split).

Input (Silver): `silver_crm_events`, all rows with `_batch_date <= batch_date`. `client_tier` is
already on every event (joined with a broadcast in Silver), so this job needs no join.

Metric definitions (also in `docs/architecture.md` and the View 3 KPI expander):
- `event_count` = number of events in the group.
- `avg_api_latency_ms` = average `latency_ms` of the group's `api_call` events; NULL for every
  other event type. For an average over several groups weight it with `event_count` of the
  `api_call` rows (the dashboard does).
- `critical_ticket_count` = number of `support_ticket` events with severity `critical`; 0 for
  every other event type.
- `pipeline_arr_delta_eur` = sum of `arr_delta_eur` of the group's `contract_renewal` events
  (signed: churn and downgrades are negative); 0 for every other event type.

Skew: `VIP_CORP_001` owns ~45 % of all events, but a `groupBy` aggregates partially inside every
map task first, so the VIP key sends one pre-aggregated row per map task and group to the shuffle
instead of its raw rows. The skewed raw-row shuffle that needed a broadcast in Silver
(`docs/skew_evidence.md`) does not exist here, so no salting is needed.

Idempotent: the mart is rebuilt from Silver on every run and overwritten.
"""

from __future__ import annotations

import argparse
import uuid

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.checks import (
    check_reconciliation,
    check_row_condition,
    check_unique_key,
    check_value_range,
)
from dq.framework import check_not_null, enforce_dq_gate, write_audit_results
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session, join_path

TABLE_NAME = "gold_client_engagement"
GRAIN = ("client_id", "client_tier", "event_type", "event_date")
OUTPUT_COLUMNS = (
    *GRAIN,
    "event_count",
    "avg_api_latency_ms",
    "critical_ticket_count",
    "pipeline_arr_delta_eur",
)
EMPTY_EVENTS_SCHEMA = (
    "event_id string, client_id string, client_tier string, event_type string, "
    "event_date date, api_latency_ms double, is_critical_ticket boolean, "
    "arr_delta_eur double, _batch_date date"
)


def build_client_engagement(events: DataFrame) -> DataFrame:
    """Pure DataFrame logic of the mart (unit-testable without Delta)."""
    is_api = F.col("event_type") == "api_call"
    is_critical = (F.col("event_type") == "support_ticket") & F.coalesce(
        F.col("is_critical_ticket"), F.lit(False)
    )
    is_renewal = F.col("event_type") == "contract_renewal"
    return (
        events.groupBy(*GRAIN)
        .agg(
            F.count(F.lit(1)).cast("long").alias("event_count"),
            F.avg(F.when(is_api, F.col("api_latency_ms"))).alias("avg_api_latency_ms"),
            F.sum(F.when(is_critical, 1).otherwise(0)).cast("long").alias("critical_ticket_count"),
            F.round(F.sum(F.when(is_renewal, F.col("arr_delta_eur")).otherwise(0.0)), 2).alias(
                "pipeline_arr_delta_eur"
            ),
        )
        .select(*OUTPUT_COLUMNS)
    )


def _read_events(spark: SparkSession, root: str, batch_date: str) -> DataFrame:
    path = join_path(root, "silver", "silver_crm_events")
    if not DeltaTable.isDeltaTable(spark, path):
        return spark.createDataFrame([], EMPTY_EVENTS_SCHEMA)
    return (
        spark.read.format("delta")
        .load(path)
        .filter(F.col("_batch_date") <= F.to_date(F.lit(batch_date)))
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Rebuild `gold/gold_client_engagement` as of `batch_date` + Gold DQ."""
    root = get_lakehouse_root(lakehouse_root)
    run_id = run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"

    events = _read_events(spark, root, batch_date).cache()
    source_events = events.count()

    mart = build_client_engagement(events).withColumn("_gold_updated_at", F.current_timestamp())
    target = join_path(root, "gold", TABLE_NAME)
    mart.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(target)

    stored = spark.read.format("delta").load(target).cache()
    stored_events = int(stored.agg(F.coalesce(F.sum("event_count"), F.lit(0))).first()[0])
    ctx = {"run_id": run_id, "batch_date": batch_date, "layer": "gold", "table_name": TABLE_NAME}
    results = [
        # hard
        check_not_null(stored, "client_id", **ctx),
        check_not_null(stored, "event_date", **ctx),
        check_unique_key(stored, list(GRAIN), **ctx),
        # every Silver event is counted in exactly one mart row (no silent loss in the aggregation)
        check_reconciliation(source_events, stored_events, 0, **ctx),
        check_value_range(stored, "avg_api_latency_ms", min_value=0.0, **ctx),
        check_row_condition(
            stored,
            "critical_ticket_count > event_count OR critical_ticket_count < 0",
            check_name="critical_tickets_within_event_count",
            severity="ERROR",
            **ctx,
        ),
        check_row_condition(
            stored,
            "event_type <> 'api_call' AND avg_api_latency_ms IS NOT NULL",
            check_name="latency_only_for_api_calls",
            severity="ERROR",
            **ctx,
        ),
        # soft
        check_not_null(stored, "client_tier", severity="WARN", **ctx),
    ]
    write_audit_results(spark, results, join_path(root, "dq", "dq_audit_results"))

    counts = {
        "rows": stored.count(),
        "events": source_events,
        "clients": stored.select("client_id").distinct().count(),
        "days": stored.select("event_date").distinct().count(),
    }
    events.unpersist()
    stored.unpersist()
    enforce_dq_gate(results)
    return counts


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_client_engagement.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = get_spark_session("gold-client-engagement")
    try:
        counts = run(spark, args.batch_date, args.lakehouse_root, args.run_id)
        summary = ", ".join(f"{k}={v}" for k, v in counts.items())
        print(f"[gold] {TABLE_NAME} batch_date={args.batch_date}: {summary}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
