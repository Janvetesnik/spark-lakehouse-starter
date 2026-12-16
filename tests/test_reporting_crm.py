"""Unit tests for View 3 metrics (`reporting/crm_metrics.py`).

Pure pandas; skipped in the Spark container (it does not mount `reporting/`), run in CI and
locally with `uv run pytest tests/test_reporting_crm.py`.
"""

from __future__ import annotations

import pytest

pd = pytest.importorskip("pandas")
cm = pytest.importorskip("reporting.crm_metrics")

COLUMNS = list(cm.ENGAGEMENT_COLUMNS)


@pytest.fixture()
def mart():
    rows = [
        # client, tier, type, date, events, avg latency, critical, arr
        ("VIP_CORP_001", "Enterprise", "api_call", "2026-01-05", 3, 100.0, 0, 0.0),
        ("VIP_CORP_001", "Enterprise", "support_ticket", "2026-01-05", 4, None, 1, 0.0),
        ("VIP_CORP_001", "Enterprise", "contract_renewal", "2026-01-05", 1, None, 0, 500.0),
        ("CLI_1", "Gold", "api_call", "2026-01-05", 1, 200.0, 0, 0.0),
        ("CLI_1", "Gold", "page_view", "2026-01-05", 2, None, 0, 0.0),
        ("CLI_1", "Gold", "api_call", "2026-01-06", 4, 50.0, 0, 0.0),
        ("CLI_1", "Gold", "support_ticket", "2026-01-06", 2, None, 2, 0.0),
        ("CLI_1", "Gold", "contract_renewal", "2026-01-06", 1, None, 0, -120.5),
    ]
    return cm.prepare(pd.DataFrame(rows, columns=COLUMNS))


def test_prepare_handles_missing_mart_and_missing_columns():
    empty = cm.prepare(None)
    assert tuple(empty.columns) == cm.ENGAGEMENT_COLUMNS and empty.empty
    partial = cm.prepare(
        pd.DataFrame({"client_id": ["C"], "event_date": ["2026-01-01"], "event_count": [2]})
    )
    assert tuple(partial.columns) == cm.ENGAGEMENT_COLUMNS
    assert partial.loc[0, "client_tier"] == "Unknown"
    assert partial.loc[0, "event_count"] == 2.0


def test_kpis_use_pooled_latency_not_an_average_of_averages(mart):
    k = cm.kpis(mart)
    assert k["events"] == 18 and k["api_calls"] == 8 and k["clients"] == 2
    # (3*100 + 1*200 + 4*50) / 8 = 87.5; a mean of the three row averages would be 116.67
    assert k["avg_api_latency_ms"] == 87.5
    assert k["critical_tickets"] == 3
    assert k["pipeline_arr_delta_eur"] == 379.5
    assert k["vip_share_pct"] == pytest.approx(8 / 18 * 100, abs=0.01)


def test_kpis_on_empty_selection():
    k = cm.kpis(cm.prepare(None))
    assert k["events"] == 0 and k["avg_api_latency_ms"] is None and k["vip_share_pct"] is None


def test_filters(mart):
    day6 = cm.filter_frame(mart, date_from=pd.Timestamp("2026-01-06"))
    assert set(day6["client_id"]) == {"CLI_1"} and day6["event_count"].sum() == 7
    gold_api = cm.filter_frame(mart, tiers=["Gold"], event_types=["api_call"])
    assert cm.weighted_latency(gold_api) == 80.0  # (1*200 + 4*50) / 5
    assert cm.filter_frame(mart, tiers=[]).empty  # an explicit empty selection selects nothing


def test_volume_by_tier_keeps_business_order(mart):
    volume = cm.volume_by_tier_and_type(mart)
    assert volume["client_tier"].tolist()[0] == "Enterprise"
    assert volume.groupby("client_tier")["event_count"].sum().to_dict() == {
        "Enterprise": 8.0,
        "Gold": 10.0,
    }


def test_vip_vs_rest_splits_the_vip_client(mart):
    split = cm.vip_vs_rest(mart)
    totals = split.groupby("client_group")["event_count"].sum().to_dict()
    assert totals == {"VIP_CORP_001": 8.0, "All other clients": 10.0}


def test_daily_trends(mart):
    latency = cm.latency_trend(mart)
    assert latency["avg_api_latency_ms"].tolist() == [125.0, 50.0]  # day 5: (300+200)/4
    assert latency["api_calls"].tolist() == [4.0, 4.0]
    tickets = cm.critical_ticket_trend(mart)
    assert tickets["critical_tickets"].tolist() == [1.0, 2.0]
    assert tickets["critical_share_pct"].tolist() == [25.0, 100.0]


def test_pipeline_and_top_clients(mart):
    pipeline = cm.pipeline_by_tier(mart).set_index("client_tier")["pipeline_arr_delta_eur"]
    assert pipeline.to_dict() == {"Enterprise": 500.0, "Gold": -120.5}
    top = cm.top_clients(mart, n=1)
    assert top.loc[0, "client_id"] == "CLI_1" and top.loc[0, "events"] == 10
    assert top.loc[0, "critical_tickets"] == 2
