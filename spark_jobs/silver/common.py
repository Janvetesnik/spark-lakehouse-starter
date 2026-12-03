"""Helpers shared by the Silver jobs of the CRM & Survey domain.

- `resolve_run_id`: manual runs get a readable, unique run id.
- `write_quarantine`: idempotent quarantine write (replace the `_batch_date` partition),
  the same pattern as the reference `transform_clients.py`.
"""

from __future__ import annotations

import uuid

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession


def resolve_run_id(batch_date: str, run_id: str | None) -> str:
    return run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"


def write_quarantine(spark: SparkSession, df: DataFrame, path: str, batch_date: str) -> None:
    """Replace the quarantine rows of `batch_date` (never duplicates on re-runs).

    `df` must contain the `_batch_date` column the table is partitioned by.
    """
    if DeltaTable.isDeltaTable(spark, path):
        DeltaTable.forPath(spark, path).delete(f"_batch_date = DATE '{batch_date}'")
        if not df.isEmpty():
            df.write.format("delta").mode("append").partitionBy("_batch_date").save(path)
    else:
        df.write.format("delta").mode("overwrite").partitionBy("_batch_date").save(path)
