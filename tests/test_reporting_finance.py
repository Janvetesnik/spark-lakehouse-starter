"""Unit tests for View 1 metrics (`reporting/finance_metrics.py`).

Pure pandas; skipped in the Spark container (it does not mount `reporting/`), run in CI and
locally with `uv run pytest tests/test_reporting_finance.py`.
"""

from __future__ import annotations

import pytest

pd = pytest.importorskip("pandas")
fm = pytest.importorskip("reporting.finance_metrics")


@pytest.fixture()
def projects():
    rows = [
        # project, month, client, status, budget, invoiced, credit, net, labor, margin, hours
        ("P1", "2026-01", "C1", "Active", 10000.0, 1500.0, -200.0, 1300.0, 880.0, 420.0, 16.0),
        ("P1", "2026-02", "C1", "Active", 10000.0, 0.0, -100.0, -100.0, 200.0, -300.0, 5.0),
        ("P2", "2026-01", "C2", "Planned", 0.0, 300.0, 0.0, 300.0, 0.0, 300.0, 0.0),
        ("P3", "2026-02", "C1", "Active", 2000.0, 0.0, 0.0, 0.0, 80.0, -80.0, 3.0),
    ]
    raw = pd.DataFrame(
        rows,
        columns=[
            "project_id", "year_month", "client_id", "project_status", "budget_eur",
            "invoiced_revenue_eur", "credit_notes_eur", "net_revenue_eur", "labor_cost_eur",
            "gross_margin_eur", "billable_hours",
        ],
    )  # fmt: skip
    return fm.prepare_projects(raw)


@pytest.fixture()
def summary():
    raw = pd.DataFrame(
        [("P1", "C1", 1080.0, 10000.0, 10.8), ("P2", "C2", 0.0, 0.0, None),
         ("P3", "C1", 2400.0, 2000.0, 120.0), ("P4", "C3", 0.0, 5000.0, 0.0)],
        columns=["project_id", "client_id", "labor_cost_eur", "budget_eur",
                 "budget_utilization_pct"],
    )  # fmt: skip
    return fm.prepare_summary(raw)


@pytest.fixture()
def departments():
    rows = [
        # department, category, month, expense, count, headcount, billable, available
        ("Data", "Hardware", "2026-01", 200.0, 1, 2, 120.0, 320.0),
        ("Data", "Training", "2026-01", 50.0, 2, 2, 120.0, 320.0),  # repeats dept-month values
        ("Data", "Hardware", "2026-02", 100.0, 1, 2, 100.0, 300.0),
        ("Sales", "Travel & Lodging", "2026-01", 75.0, 3, 1, 0.0, 0.0),
    ]
    raw = pd.DataFrame(
        rows,
        columns=["department", "category", "year_month", "total_expense_eur", "expense_count",
                 "headcount", "billable_hours", "available_hours"],
    )  # fmt: skip
    return fm.prepare_departments(raw)


def test_missing_marts_give_empty_frames_and_zero_kpis():
    empty = fm.prepare_projects(None)
    assert empty.empty and tuple(empty.columns) == fm.PROJECT_COLUMNS
    k = fm.kpis(empty)
    assert (k["net_revenue_eur"], k["projects"], k["gross_margin_pct"]) == (0.0, 0, None)
    assert fm.monthly_trend(empty).empty
    assert fm.department_expenses(fm.prepare_departments(None)).empty
    assert int(fm.budget_burn(fm.prepare_summary(None))["projects"].sum()) == 0


def test_kpis_recompute_margin_pct_from_sums(projects):
    k = fm.kpis(projects)
    assert (k["invoiced_revenue_eur"], k["credit_notes_eur"]) == (1800.0, -300.0)
    assert (k["net_revenue_eur"], k["labor_cost_eur"], k["gross_margin_eur"]) == (
        1500.0,
        1160.0,
        340.0,
    )
    assert k["gross_margin_pct"] == round(340.0 / 1500.0 * 100, 2)  # not an average of rows
    assert k["projects"] == 3


def test_filters_and_monthly_trend(projects):
    jan = fm.filter_frame(projects, month_from="2026-01", month_to="2026-01")
    assert set(jan["project_id"]) == {"P1", "P2"}
    only_c1 = fm.filter_frame(projects, clients=["C1"], statuses=["Active"])
    assert set(only_c1["project_id"]) == {"P1", "P3"}

    trend = fm.monthly_trend(projects)
    assert trend["year_month"].tolist() == ["2026-01", "2026-02"]
    feb = trend.set_index("year_month").loc["2026-02"]
    assert (feb["net_revenue_eur"], feb["gross_margin_eur"]) == (-100.0, -380.0)
    assert pd.isna(feb["gross_margin_pct"])  # net revenue < 0: no misleading +380 %
    assert fm.margin_pct(-380.0, -100.0) is None
    assert fm.margin_pct(50.0, 200.0) == 25.0


def test_top_bottom_projects_over_selected_months(projects):
    totals = fm.project_totals(projects)
    p1 = totals.set_index("project_id").loc["P1"]
    assert (p1["net_revenue_eur"], p1["gross_margin_eur"]) == (1200.0, 120.0)
    p3 = totals.set_index("project_id").loc["P3"]
    assert pd.isna(p3["gross_margin_pct"])  # no revenue -> no margin %

    top, bottom = fm.top_bottom_projects(totals, n=2)
    assert top["project_id"].tolist() == ["P2", "P1"]
    assert bottom["project_id"].tolist() == ["P3", "P1"]


def test_budget_burn_bands(summary):
    bands = fm.budget_burn(summary).set_index("band")["projects"]
    assert bands["< 25 %"] == 2  # P1 (10.8 %) and P4 (0 %)
    assert bands["> 100 % (over budget)"] == 1  # P3
    assert bands["no budget"] == 1  # P2 (budget 0 -> NULL)
    assert int(bands.sum()) == len(summary)


def test_department_expenses_and_deduplicated_utilization(departments):
    expenses = fm.department_expenses(departments)
    data_hw = expenses[(expenses["department"] == "Data") & (expenses["category"] == "Hardware")]
    assert data_hw["total_expense_eur"].iloc[0] == 300.0
    assert expenses["total_expense_eur"].sum() == 425.0

    util = fm.department_utilization(departments).set_index("department")
    # Data: (120 + 100) / (320 + 300); the repeated 2026-01 category row is counted once
    assert util.loc["Data", "billable_hours"] == 220.0
    assert util.loc["Data", "billable_utilization_pct"] == round(220.0 / 620.0 * 100, 2)
    assert pd.isna(util.loc["Sales", "billable_utilization_pct"])  # 0 available hours
