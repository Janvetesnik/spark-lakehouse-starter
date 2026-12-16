"""Tests for the Gold mart `gold_client_engagement` (C4)."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from dq.framework import DQGateFailedError
from spark_jobs.common.spark_session import join_path
from spark_jobs.gold.build_client_engagement import (
    GRAIN,
    OUTPUT_COLUMNS,
    build_client_engagement,
    run,
)

BATCH = "2026-01-06"
D5, D6 = date(2026, 1, 5), date(2026, 1, 6)
SCHEMA = (
    "event_id string, client_id string, client_tier string, event_type string, "
    "event_date date, api_latency_ms double, is_critical_ticket boolean, "
    "arr_delta_eur double, _batch_date date"
)

EVENTS = [
    # VIP, day 5: 2 api calls (latency 100 / 200), 2 tickets (1 critical), 1 renewal, 1 page view
    ("E1", "VIP", "Enterprise", "api_call", D5, 100.0, None, None, D5),
    ("E2", "VIP", "Enterprise", "api_call", D5, 200.0, None, None, D5),
    ("E3", "VIP", "Enterprise", "support_ticket", D5, None, True, None, D5),
    ("E4", "VIP", "Enterprise", "support_ticket", D5, None, False, None, D5),
    ("E5", "VIP", "Enterprise", "contract_renewal", D5, None, None, 1000.5, D5),
    ("E6", "VIP", "Enterprise", "contract_renewal", D5, None, None, -400.25, D5),
    ("E7", "VIP", "Enterprise", "page_view", D5, None, None, None, D5),
    # another client, day 6
    ("E8", "ACME", "Gold", "api_call", D6, 50.0, None, None, D6),
    ("E9", "ACME", "Gold", "support_ticket", D6, None, True, None, D6),
]


def _frame(spark, rows=EVENTS):
    return spark.createDataFrame(rows, SCHEMA)


def _by_key(df) -> dict[tuple, dict]:
    return {tuple(r[c] for c in GRAIN): r.asDict() for r in df.collect()}


def test_metrics_per_event_type(spark) -> None:
    mart = build_client_engagement(_frame(spark))
    assert tuple(mart.columns) == OUTPUT_COLUMNS
    rows = _by_key(mart)

    api = rows[("VIP", "Enterprise", "api_call", D5)]
    assert api["event_count"] == 2 and api["avg_api_latency_ms"] == 150.0
    assert api["critical_ticket_count"] == 0 and api["pipeline_arr_delta_eur"] == 0.0

    ticket = rows[("VIP", "Enterprise", "support_ticket", D5)]
    assert ticket["event_count"] == 2 and ticket["critical_ticket_count"] == 1
    assert ticket["avg_api_latency_ms"] is None  # latency only exists for api calls

    renewal = rows[("VIP", "Enterprise", "contract_renewal", D5)]
    assert renewal["pipeline_arr_delta_eur"] == 600.25  # signed sum, churn is negative

    page = rows[("VIP", "Enterprise", "page_view", D5)]
    assert page["event_count"] == 1 and page["critical_ticket_count"] == 0
    assert len(rows) == 6  # 4 VIP groups + 2 ACME groups


def test_run_is_idempotent_reconciles_and_is_audited(spark, tmp_path: Path) -> None:
    lakehouse = str(tmp_path / "lakehouse")
    _frame(spark).write.format("delta").save(join_path(lakehouse, "silver", "silver_crm_events"))

    first = run(spark, BATCH, lakehouse, "run-1")
    second = run(spark, BATCH, lakehouse, "run-2")
    assert first == second == {"rows": 6, "events": 9, "clients": 2, "days": 2}

    mart = spark.read.format("delta").load(join_path(lakehouse, "gold", "gold_client_engagement"))
    assert mart.count() == 6
    assert mart.agg({"event_count": "sum"}).first()[0] == 9  # every Silver event is counted once

    audit = spark.read.format("delta").load(join_path(lakehouse, "dq", "dq_audit_results"))
    mine = audit.filter("table_name = 'gold_client_engagement' AND layer = 'gold'")
    assert mine.filter("status = 'FAIL'").count() == 0
    assert (
        mine.filter("check_name = 'reconciliation_no_silent_loss' AND status = 'PASS'").count() == 1
    )
    assert mine.select("run_id").distinct().first()["run_id"] == "run-2"  # re-run replaced audit


def test_events_after_batch_date_are_excluded(spark, tmp_path: Path) -> None:
    lakehouse = str(tmp_path / "lakehouse")
    _frame(spark).write.format("delta").save(join_path(lakehouse, "silver", "silver_crm_events"))
    counts = run(spark, "2026-01-05", lakehouse, "early")  # day 6 not delivered yet
    assert counts == {"rows": 4, "events": 7, "clients": 1, "days": 1}


def test_missing_silver_table_gives_empty_mart(spark, tmp_path: Path) -> None:
    lakehouse = str(tmp_path / "lakehouse")
    counts = run(spark, BATCH, lakehouse, "empty")
    assert counts == {"rows": 0, "events": 0, "clients": 0, "days": 0}


def test_negative_latency_fails_the_hard_gate(spark, tmp_path: Path) -> None:
    lakehouse = str(tmp_path / "lakehouse")
    bad = _frame(spark, [("B1", "VIP", "Enterprise", "api_call", D5, -5.0, None, None, D5)])
    bad.write.format("delta").save(join_path(lakehouse, "silver", "silver_crm_events"))
    with pytest.raises(DQGateFailedError):
        run(spark, BATCH, lakehouse, "bad")
