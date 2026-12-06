"""Pytest fixtures for local PySpark & Delta Lake unit tests."""

from __future__ import annotations

import contextlib
from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession

from spark_jobs.common.spark_session import get_spark_session


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    """Provide a local Delta-enabled SparkSession shared across the test session.

    The whole suite (~100 tests) runs in ONE JVM. Memory that one test leaves behind stays for
    all later tests, and on a small CI runner the chunked Silver finance test then failed with
    "Failed to allocate a page", the heartbeats timed out and the SparkContext died, which
    failed every later test. Hence: 3 GB driver heap, a smaller protected storage share
    (`storageFraction` 0.2, so execution can evict cached blocks) and the per-test cleanup below.
    """
    session = get_spark_session(
        app_name="test-clients-pipeline",
        master="local[2]",
        shuffle_partitions=2,
        extra_conf={
            "spark.ui.enabled": "false",
            "spark.eventLog.enabled": "false",
            "spark.sql.warehouse.dir": "/tmp/spark-warehouse-tests",
            "spark.driver.memory": "3g",
            "spark.memory.storageFraction": "0.2",
        },
    )
    yield session
    session.stop()


def release_spark_memory(session: SparkSession) -> None:
    """Free everything a test may have left in memory.

    - `catalog.clearCache()`: DataFrames cached with `.cache()` / `.persist()`;
    - persistent RDDs: Delta keeps the state of every table snapshot it has read as a
      persisted RDD, which `clearCache()` does not release (the suite creates hundreds of
      small Delta tables in tmp dirs);
    - `DeltaLog.clearCache()`: Delta's in-JVM cache of table logs and snapshots.
    """
    session.catalog.clearCache()
    with contextlib.suppress(Exception):
        for rdd in list(session.sparkContext._jsc.getPersistentRDDs().values()):
            rdd.unpersist(False)
    with contextlib.suppress(Exception):
        session._jvm.org.apache.spark.sql.delta.DeltaLog.clearCache()


@pytest.fixture(autouse=True)
def _free_spark_memory() -> Iterator[None]:
    """Release Spark memory after every test so one test cannot starve the next ones.

    Uses the active session only (never starts Spark), so pure-Python tests stay Spark-free.
    """
    yield
    session = SparkSession.getActiveSession()
    if session is not None:
        release_spark_memory(session)
