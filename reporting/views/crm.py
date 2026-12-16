"""View 3 "CRM Client Engagement" (C6, Role C).

Reads only the Gold table `gold_client_engagement`. All numbers come from
`reporting/crm_metrics.py`.
"""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st

from reporting import crm_metrics as cm
from reporting.db import read_delta_table

ENGAGEMENT = "gold/gold_client_engagement"

DEFINITIONS: list[tuple[str, str]] = [
    ("Events", "Number of CRM events (all five event types) in the selected days."),
    (
        "VIP_CORP_001 share",
        "Events of VIP_CORP_001 ÷ all selected events × 100. The VIP client generates ~45 % of "
        "all traffic, which is why Silver broadcasts the client dimension (docs/skew_evidence.md).",
    ),
    (
        "Avg API latency",
        "Mean `latency_ms` of the selected API calls, weighted by the number of calls "
        "(never an average of daily averages).",
    ),
    (
        "Critical tickets",
        "Support tickets with severity `critical`; the share is critical ÷ all support tickets.",
    ),
    (
        "Pipeline ARR change",
        "Σ `arr_delta_eur` of contract renewals; signed, churn and downgrades are negative.",
    ),
]

COLUMN_LABELS = {
    "client_id": "Client",
    "client_tier": "Tier",
    "events": "Events",
    "avg_api_latency_ms": "Avg API latency ms",
    "critical_tickets": "Critical tickets",
    "pipeline_arr_delta_eur": "Pipeline ARR Δ €",
}


@st.cache_data(ttl=60, show_spinner="Loading CRM engagement mart ...")
def load() -> pd.DataFrame:
    return cm.prepare(read_delta_table(ENGAGEMENT))


def _eur(value: float | None) -> str:
    """Compact EUR for KPI tiles (€ 200.90 M, € 812.4 k); exact values are in the tables."""
    if value is None:
        return "–"
    size = abs(value)
    if size >= 1_000_000:
        return f"€ {value / 1_000_000:,.2f} M"
    if size >= 10_000:
        return f"€ {value / 1_000:,.1f} k"
    return f"€ {value:,.0f}"


def render() -> None:
    st.subheader("CRM Client Engagement")
    st.caption(f"Source: `{ENGAGEMENT}` (Gold only).")
    with st.expander("How the CRM KPIs are defined"):
        st.dataframe(
            pd.DataFrame(DEFINITIONS, columns=["KPI", "Definition"]),
            use_container_width=True,
            hide_index=True,
        )

    engagement = load()
    if engagement.empty:
        st.info("The CRM Gold mart is not built yet (run `build_client_engagement`).")
        return

    # --- filters ---------------------------------------------------------------------------
    first, last = (d.date() for d in cm.date_bounds(engagement))
    c1, c2, c3 = st.columns([2, 1, 1])
    if first < last:
        date_from, date_to = c1.slider(
            "Event dates", min_value=first, max_value=last, value=(first, last), key="crm_dates"
        )
    else:
        date_from = date_to = first
        c1.markdown(f"**Day:** {first}")
    tiers = [t for t in cm.TIER_ORDER if t in set(engagement["client_tier"])]
    tiers += sorted(set(engagement["client_tier"]) - set(tiers))
    sel_tiers = c2.multiselect("Client tier", tiers, default=[], placeholder="All", key="crm_tier")
    types = sorted(engagement["event_type"].unique())
    sel_types = c3.multiselect("Event type", types, default=[], placeholder="All", key="crm_type")

    view = cm.filter_frame(
        engagement,
        date_from=pd.Timestamp(date_from),
        date_to=pd.Timestamp(date_to),
        tiers=sel_tiers or None,
        event_types=sel_types or None,
    )
    if view.empty:
        st.info("No events for the selected filters.")
        return
    k = cm.kpis(view)

    # --- KPI tiles ---------------------------------------------------------------------------
    t = st.columns(6)
    t[0].metric("Events", f"{k['events']:,}")
    t[1].metric(
        "VIP_CORP_001 share", "–" if k["vip_share_pct"] is None else f"{k['vip_share_pct']} %"
    )
    t[2].metric(
        "Avg API latency",
        "–" if k["avg_api_latency_ms"] is None else f"{k['avg_api_latency_ms']:,.0f} ms",
    )
    t[3].metric("Critical tickets", f"{k['critical_tickets']:,}")
    t[4].metric("Pipeline ARR change", _eur(k["pipeline_arr_delta_eur"]))
    t[5].metric("Active clients", f"{k['clients']:,}")

    # --- event volume by tier and type ---------------------------------------------------------
    st.markdown("#### Event volume by client tier and event type")
    volume = cm.volume_by_tier_and_type(view)
    v1, v2 = st.columns([3, 2])
    v1.plotly_chart(
        px.bar(
            volume, x="client_tier", y="event_count", color="event_type", barmode="stack",
            title="Events by client tier and event type",
            labels={"client_tier": "Tier", "event_count": "Events", "event_type": "Event type"},
            category_orders={"client_tier": list(cm.TIER_ORDER)},
        ),
        use_container_width=True,
    )  # fmt: skip
    vip = cm.vip_vs_rest(view)
    v2.plotly_chart(
        px.bar(
            vip, x="event_type", y="event_count", color="client_group", barmode="group",
            title=f"{cm.VIP_CLIENT_ID} vs. all other clients",
            labels={"event_type": "", "event_count": "Events", "client_group": ""},
        ),
        use_container_width=True,
    )  # fmt: skip

    # --- API latency and critical ticket trends ------------------------------------------------
    st.markdown("#### Trends")
    l_trend, c_trend = cm.latency_trend(view), cm.critical_ticket_trend(view)
    t1, t2 = st.columns(2)
    if l_trend.empty:
        t1.info("No API calls in the selection.")
    else:
        t1.plotly_chart(
            px.line(
                l_trend, x="event_date", y="avg_api_latency_ms", markers=True,
                title="Average API latency per day (ms, weighted by calls)",
                labels={"event_date": "Day", "avg_api_latency_ms": "ms"},
            ),
            use_container_width=True,
        )  # fmt: skip
    if c_trend.empty:
        t2.info("No support tickets in the selection.")
    else:
        t2.plotly_chart(
            px.bar(
                c_trend, x="event_date", y="critical_tickets",
                title="Critical support tickets per day",
                labels={"event_date": "Day", "critical_tickets": "Critical tickets"},
            ),
            use_container_width=True,
        )  # fmt: skip

    # --- pipeline and top clients --------------------------------------------------------------
    p1, p2 = st.columns([2, 3])
    pipeline = cm.pipeline_by_tier(view)
    if pipeline.empty:
        p1.info("No contract renewals in the selection.")
    else:
        p1.plotly_chart(
            px.bar(
                pipeline, x="client_tier", y="pipeline_arr_delta_eur",
                title="Pipeline ARR change by tier (EUR)",
                labels={"client_tier": "Tier", "pipeline_arr_delta_eur": "EUR"},
                category_orders={"client_tier": list(cm.TIER_ORDER)},
            ),
            use_container_width=True,
        )  # fmt: skip
    p2.markdown("**Busiest clients**")
    n = p2.slider("Clients", 5, 25, 10, key="crm_n")
    p2.dataframe(
        cm.top_clients(view, n).rename(columns=COLUMN_LABELS),
        use_container_width=True,
        hide_index=True,
    )
