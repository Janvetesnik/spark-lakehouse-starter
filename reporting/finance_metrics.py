"""Pure pandas metrics for View 1 "Finance & Project Profitability".

Sources (Gold only):
- `gold/gold_project_profitability`: one row per `(project_id, year_month)`;
- `gold/gold_project_summary`: one row per project, totals up to the last processed day;
- `gold/gold_department_finance`: one row per `(department, category, year_month)`.

KPI formulas follow `docs/SANITY_CHECKS.md` §2.3. Percentages are always recomputed from the
filtered sums (never averaged over rows), so a filtered view shows the true ratio.
"""

from __future__ import annotations

from collections.abc import Iterable

import pandas as pd

MONEY = (
    "invoiced_revenue_eur",
    "credit_notes_eur",
    "net_revenue_eur",
    "labor_cost_eur",
    "gross_margin_eur",
)
PROJECT_COLUMNS = (
    "project_id",
    "year_month",
    "client_id",
    "project_status",
    "budget_eur",
    *MONEY,
    "billable_hours",
    "gross_margin_pct",
    "budget_utilization_pct",
)
SUMMARY_COLUMNS = (
    "project_id",
    "client_id",
    "project_status",
    "budget_eur",
    *MONEY,
    "billable_hours",
    "gross_margin_pct",
    "budget_utilization_pct",
)
DEPARTMENT_COLUMNS = (
    "department",
    "category",
    "year_month",
    "total_expense_eur",
    "expense_count",
    "headcount",
    "billable_hours",
    "available_hours",
    "billable_utilization_pct",
)
NUMERIC = (
    *MONEY,
    "budget_eur",
    "billable_hours",
    "gross_margin_pct",
    "budget_utilization_pct",
    "total_expense_eur",
    "expense_count",
    "headcount",
    "available_hours",
    "billable_utilization_pct",
)
BURN_BANDS: tuple[tuple[str, float, float], ...] = (
    ("< 25 %", float("-inf"), 25.0),
    ("25–50 %", 25.0, 50.0),
    ("50–75 %", 50.0, 75.0),
    ("75–100 %", 75.0, 100.0),
    ("> 100 % (over budget)", 100.0, float("inf")),
)


def pct(numerator: float, denominator: float) -> float | None:
    """`numerator / denominator x 100` rounded to 2 decimals; None if the denominator is 0/NaN."""
    if denominator is None or pd.isna(denominator) or denominator == 0:
        return None
    return round(float(numerator) / float(denominator) * 100, 2)


def margin_pct(margin: float, net_revenue: float) -> float | None:
    """Gross margin % for display: None unless net revenue is positive.

    The Gold mart follows SANITY_CHECKS (NULL only when net = 0); with negative net revenue
    (credit notes > invoices) the ratio of two negatives would show e.g. +124 % for a loss.
    """
    if net_revenue is None or pd.isna(net_revenue) or net_revenue <= 0:
        return None
    return pct(margin, net_revenue)


def _prepare(raw: pd.DataFrame | None, columns: Iterable[str]) -> pd.DataFrame:
    columns = list(columns)
    if raw is None or raw.empty:
        return pd.DataFrame({c: pd.Series(dtype="object") for c in columns})
    df = raw.copy()
    for col in columns:
        if col not in df.columns:
            df[col] = pd.NA
        elif col in NUMERIC:
            df[col] = pd.to_numeric(df[col]).astype("float64")
    for col in ("client_id", "project_status", "department", "category"):
        if col in df.columns:
            df[col] = df[col].fillna("Unknown")
    return df[columns]


def prepare_projects(raw: pd.DataFrame | None) -> pd.DataFrame:
    return _prepare(raw, PROJECT_COLUMNS)


def prepare_summary(raw: pd.DataFrame | None) -> pd.DataFrame:
    return _prepare(raw, SUMMARY_COLUMNS)


def prepare_departments(raw: pd.DataFrame | None) -> pd.DataFrame:
    return _prepare(raw, DEPARTMENT_COLUMNS)


def months(df: pd.DataFrame) -> list[str]:
    return sorted(df["year_month"].dropna().unique().tolist()) if "year_month" in df else []


def filter_frame(
    df: pd.DataFrame,
    *,
    month_from: str | None = None,
    month_to: str | None = None,
    clients: Iterable[str] | None = None,
    statuses: Iterable[str] | None = None,
    departments: Iterable[str] | None = None,
) -> pd.DataFrame:
    """Filter by month range (inclusive, `yyyy-MM`), client, project status and department."""
    mask = pd.Series(True, index=df.index)
    if month_from and "year_month" in df:
        mask &= df["year_month"] >= month_from
    if month_to and "year_month" in df:
        mask &= df["year_month"] <= month_to
    if clients is not None and "client_id" in df:
        mask &= df["client_id"].isin(list(clients))
    if statuses is not None and "project_status" in df:
        mask &= df["project_status"].isin(list(statuses))
    if departments is not None and "department" in df:
        mask &= df["department"].isin(list(departments))
    return df[mask]


def kpis(projects: pd.DataFrame) -> dict[str, float | int | None]:
    """Headline KPIs over the (filtered) monthly project rows."""
    sums = {c: float(projects[c].sum()) if not projects.empty else 0.0 for c in MONEY}
    hours = float(projects["billable_hours"].sum()) if not projects.empty else 0.0
    return {
        **{c: round(v, 2) for c, v in sums.items()},
        "billable_hours": round(hours, 2),
        "gross_margin_pct": margin_pct(sums["gross_margin_eur"], sums["net_revenue_eur"]),
        "projects": int(projects["project_id"].nunique()) if not projects.empty else 0,
    }


def monthly_trend(projects: pd.DataFrame) -> pd.DataFrame:
    """Per month: invoiced revenue, credit notes, net revenue, labour cost, margin and margin %."""
    if projects.empty:
        return pd.DataFrame(columns=["year_month", *MONEY, "gross_margin_pct"])
    trend = projects.groupby("year_month", as_index=False)[list(MONEY)].sum()
    trend["gross_margin_pct"] = [
        margin_pct(m, r)
        for m, r in zip(trend["gross_margin_eur"], trend["net_revenue_eur"], strict=True)
    ]
    return trend.sort_values("year_month").reset_index(drop=True)


def project_totals(projects: pd.DataFrame) -> pd.DataFrame:
    """One row per project over the selected months (margin % recomputed from the sums)."""
    columns = ["project_id", "client_id", "project_status", "budget_eur", *MONEY, "billable_hours"]
    if projects.empty:
        return pd.DataFrame(columns=[*columns, "gross_margin_pct"])
    totals = projects.groupby(
        ["project_id", "client_id", "project_status"], as_index=False, dropna=False
    ).agg(
        budget_eur=("budget_eur", "max"),
        **{c: (c, "sum") for c in (*MONEY, "billable_hours")},
    )
    totals["gross_margin_pct"] = [
        margin_pct(m, r)
        for m, r in zip(totals["gross_margin_eur"], totals["net_revenue_eur"], strict=True)
    ]
    return totals


def top_bottom_projects(
    totals: pd.DataFrame, n: int = 10, by: str = "gross_margin_eur"
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """(top n, bottom n) projects by `by` (projects without a value are left out)."""
    ranked = totals.dropna(subset=[by]).sort_values(by, ascending=False)
    top = ranked.head(n).reset_index(drop=True)
    bottom = ranked.tail(n).sort_values(by).reset_index(drop=True)
    return top, bottom


def budget_burn(summary: pd.DataFrame) -> pd.DataFrame:
    """Number of projects per budget-utilization band (labour cost so far ÷ budget)."""
    rows = []
    util = summary["budget_utilization_pct"] if not summary.empty else pd.Series(dtype="float64")
    for label, low, high in BURN_BANDS:
        rows.append({"band": label, "projects": int(((util >= low) & (util < high)).sum())})
    rows.append({"band": "no budget", "projects": int(util.isna().sum())})
    return pd.DataFrame(rows)


def department_expenses(departments: pd.DataFrame) -> pd.DataFrame:
    """Total expenses per `(department, category)` over the selected months."""
    if departments.empty:
        return pd.DataFrame(
            columns=["department", "category", "total_expense_eur", "expense_count"]
        )
    return (
        departments.groupby(["department", "category"], as_index=False)[
            ["total_expense_eur", "expense_count"]
        ]
        .sum()
        .sort_values("total_expense_eur", ascending=False)
        .reset_index(drop=True)
    )


def department_utilization(departments: pd.DataFrame) -> pd.DataFrame:
    """Billable utilization per department over the selected months.

    Headcount, hours and utilization repeat on every category row of a department-month in
    `gold_department_finance`, so they are de-duplicated per `(department, year_month)` before
    summing: utilization = Σ billable_hours ÷ Σ available_hours x 100.
    """
    columns = ["department", "billable_hours", "available_hours", "billable_utilization_pct"]
    if departments.empty:
        return pd.DataFrame(columns=columns)
    per_month = departments.drop_duplicates(["department", "year_month"])
    util = per_month.groupby("department", as_index=False)[
        ["billable_hours", "available_hours"]
    ].sum()
    util["billable_utilization_pct"] = [
        pct(b, a) for b, a in zip(util["billable_hours"], util["available_hours"], strict=True)
    ]
    return util[columns].sort_values("department").reset_index(drop=True)
