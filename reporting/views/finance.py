"""View 1 "Finance & Project Profitability" (B6, Role B).

Reads only Gold tables: `gold_project_profitability`, `gold_project_summary` and
`gold_department_finance`. All numbers come from `reporting/finance_metrics.py`.
"""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st

from reporting import finance_metrics as fm
from reporting.db import read_delta_table

PROJECTS = "gold/gold_project_profitability"
SUMMARY = "gold/gold_project_summary"
DEPARTMENTS = "gold/gold_department_finance"

DEFINITIONS: list[tuple[str, str]] = [
    ("Invoiced revenue", "Σ amount_eur of invoices (credit notes excluded), month of issued_date."),
    ("Credit notes", "Σ amount_eur of credit notes (negative amounts)."),
    ("Net revenue", "Invoiced revenue + credit notes (credit notes are negative)."),
    (
        "Labor cost",
        "Σ hours × hourly_rate_eur, with the employee's rate valid on work_date "
        "(point-in-time SCD2 join), month of work_date.",
    ),
    ("Gross margin", "Net revenue − labor cost."),
    (
        "Gross margin %",
        "Gross margin ÷ net revenue × 100; shown only when net revenue is positive "
        "(with net revenue ≤ 0 the ratio is not meaningful).",
    ),
    (
        "Budget burn",
        "Labor cost so far ÷ project budget × 100 (from gold_project_summary, all months up to "
        "the last processed day); empty when the budget is 0.",
    ),
    (
        "Billable utilization",
        "Billable hours ÷ (headcount × business days × 8) × 100 per department "
        "(gold_department_finance).",
    ),
]


@st.cache_data(ttl=60, show_spinner="Loading finance marts ...")
def load() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    return (
        fm.prepare_projects(read_delta_table(PROJECTS)),
        fm.prepare_summary(read_delta_table(SUMMARY)),
        fm.prepare_departments(read_delta_table(DEPARTMENTS)),
    )


MEASURE_LABELS = {
    "invoiced_revenue_eur": "Invoiced revenue",
    "credit_notes_eur": "Credit notes",
    "net_revenue_eur": "Net revenue",
    "labor_cost_eur": "Labor cost",
}

COLUMN_LABELS = {
    "project_id": "Project",
    "client_id": "Client",
    "project_status": "Status",
    "budget_eur": "Budget €",
    "net_revenue_eur": "Net revenue €",
    "labor_cost_eur": "Labor €",
    "gross_margin_eur": "Margin €",
    "gross_margin_pct": "Margin %",
    "budget_utilization_pct": "Burn %",
}


def _table(df: pd.DataFrame) -> pd.DataFrame:
    """Short column names so the side-by-side tables fit without horizontal scrolling."""
    return df.rename(columns=COLUMN_LABELS)


def _eur(value: float | None) -> str:
    """Compact EUR for KPI tiles (€ 25.26 M, € 812.4 k); exact values are in the tables."""
    if value is None:
        return "–"
    size = abs(value)
    if size >= 1_000_000:
        return f"€ {value / 1_000_000:,.2f} M"
    if size >= 10_000:
        return f"€ {value / 1_000:,.1f} k"
    return f"€ {value:,.0f}"


def render() -> None:
    st.subheader("Finance & Project Profitability")
    st.caption(f"Sources: `{PROJECTS}`, `{SUMMARY}`, `{DEPARTMENTS}` (Gold only).")
    with st.expander("How the finance KPIs are defined"):
        st.dataframe(
            pd.DataFrame(DEFINITIONS, columns=["KPI", "Definition"]),
            use_container_width=True,
            hide_index=True,
        )

    projects, summary, departments = load()
    if projects.empty and departments.empty:
        st.info(
            "The finance Gold marts are not built yet "
            "(run `build_project_profitability` and `build_department_finance`)."
        )
        return

    # --- filters ---------------------------------------------------------------------------
    all_months = sorted(set(fm.months(projects)) | set(fm.months(departments)))
    c1, c2, c3 = st.columns([2, 1, 1])
    if len(all_months) > 1:
        month_from, month_to = c1.select_slider(
            "Months", options=all_months, value=(all_months[0], all_months[-1]), key="fin_months"
        )
    else:
        month_from = month_to = all_months[0] if all_months else None
        c1.markdown(f"**Month:** {month_from or '–'}")
    clients = sorted(projects["client_id"].dropna().unique())
    sel_clients = c2.multiselect("Client", clients, default=[], placeholder="All", key="fin_cli")
    statuses = sorted(projects["project_status"].dropna().unique())
    sel_status = c3.multiselect(
        "Project status", statuses, default=[], placeholder="All", key="fin_status"
    )

    view = fm.filter_frame(
        projects,
        month_from=month_from,
        month_to=month_to,
        clients=sel_clients or None,
        statuses=sel_status or None,
    )
    k = fm.kpis(view)

    # --- KPI tiles ---------------------------------------------------------------------------
    t = st.columns(6)
    t[0].metric("Invoiced revenue", _eur(k["invoiced_revenue_eur"]))
    t[1].metric("Credit notes", _eur(k["credit_notes_eur"]))
    t[2].metric("Net revenue", _eur(k["net_revenue_eur"]))
    t[3].metric("Labor cost", _eur(k["labor_cost_eur"]))
    t[4].metric("Gross margin", _eur(k["gross_margin_eur"]))
    t[5].metric(
        "Gross margin %", "–" if k["gross_margin_pct"] is None else f"{k['gross_margin_pct']} %"
    )

    # --- net revenue vs credit notes and labor cost per month ---------------------------------
    trend = fm.monthly_trend(view)
    if not trend.empty:
        long = trend.melt(
            id_vars="year_month",
            value_vars=["invoiced_revenue_eur", "credit_notes_eur", "net_revenue_eur",
                        "labor_cost_eur"],
            var_name="measure", value_name="eur",
        )  # fmt: skip
        long["measure"] = long["measure"].map(MEASURE_LABELS)
        trend_fig = px.bar(
            long, x="year_month", y="eur", color="measure", barmode="group",
            title="Net revenue vs. credit notes and labor cost per month (EUR)",
            labels={"year_month": "Month", "eur": "EUR", "measure": ""},
        )  # fmt: skip
        trend_fig.update_xaxes(type="category")  # "2026-01" is a label, not a timestamp
        st.plotly_chart(trend_fig, use_container_width=True)

    # --- top / bottom margin projects ----------------------------------------------------------
    st.markdown("#### Top and bottom projects by gross margin")
    n = st.slider("Projects per list", 5, 25, 10, key="fin_n")
    top, bottom = fm.top_bottom_projects(fm.project_totals(view), n=n)
    shown = ["project_id", "project_status", "net_revenue_eur", "labor_cost_eur",
             "gross_margin_eur", "gross_margin_pct"]  # fmt: skip
    left, right = st.columns(2)
    left.markdown("**Top margin**")
    left.dataframe(_table(top[shown]), use_container_width=True, hide_index=True)
    right.markdown("**Bottom margin**")
    right.dataframe(_table(bottom[shown]), use_container_width=True, hide_index=True)

    # --- budget burn ---------------------------------------------------------------------------
    st.markdown("#### Budget burn (labor cost so far ÷ budget)")
    burn_summary = fm.filter_frame(
        summary, clients=sel_clients or None, statuses=sel_status or None
    )
    b1, b2 = st.columns(2)
    b1.plotly_chart(
        px.bar(
            fm.budget_burn(burn_summary), x="band", y="projects",
            title="Projects per budget-burn band", labels={"band": "", "projects": "Projects"},
        ),
        use_container_width=True,
    )  # fmt: skip
    burn_cols = ["project_id", "client_id", "budget_eur", "labor_cost_eur",
                 "budget_utilization_pct"]  # fmt: skip
    b2.markdown("**Highest budget burn**")
    b2.dataframe(
        _table(
            burn_summary.dropna(subset=["budget_utilization_pct"])
            .sort_values("budget_utilization_pct", ascending=False)
            .head(n)[burn_cols]
        ),
        use_container_width=True,
        hide_index=True,
    )

    # --- departmental expense breakdown ------------------------------------------------------
    st.markdown("#### Departmental expense breakdown")
    if departments.empty:
        st.info("`gold_department_finance` is not built yet (run `build_department_finance`).")
        return
    deps = sorted(departments["department"].dropna().unique())
    sel_deps = st.multiselect("Department", deps, default=[], placeholder="All", key="fin_dep")
    dep_view = fm.filter_frame(
        departments, month_from=month_from, month_to=month_to, departments=sel_deps or None
    )
    expenses = fm.department_expenses(dep_view)
    if expenses.empty:
        st.info("No department expenses for the selected filters.")
        return
    d1, d2 = st.columns(2)
    d1.plotly_chart(
        px.bar(
            expenses, x="total_expense_eur", y="department", color="category", orientation="h",
            title="Expenses by department and category (EUR)",
            labels={"total_expense_eur": "EUR", "department": "", "category": "Category"},
        ),
        use_container_width=True,
    )  # fmt: skip
    d2.plotly_chart(
        px.bar(
            fm.department_utilization(dep_view), x="department", y="billable_utilization_pct",
            title="Billable utilization by department (%)",
            labels={"department": "", "billable_utilization_pct": "%"},
        ),
        use_container_width=True,
    )  # fmt: skip
