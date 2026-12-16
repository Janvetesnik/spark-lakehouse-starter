"""View 2 "HR, Attrition & eNPS Pulse" (Role A).

Reads only Gold tables: `gold_hr_enps_analytics`, `gold_employee_churn_features` and (comment
section, NLP bonus) `gold_survey_comment_sentiment`. All numbers come from
`reporting/hr_metrics.py`.
"""

from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st

from reporting import hr_metrics as hm
from reporting.db import read_delta_table
from reporting.views import comment_insights

ENPS_MART = "gold/gold_hr_enps_analytics"
CHURN_MART = "gold/gold_employee_churn_features"
ATTRITION_COLORS = {"Voluntary": "#ef6c00", "Involuntary": "#6d4c41"}

DEFINITIONS: list[tuple[str, str]] = [
    (
        "eNPS",
        "% promoters (Q01 = 9–10) − % detractors (Q01 = 0–6) of the respondents, −100 … +100. "
        "Passives (7–8) count in the denominator. Recomputed from the counts of the filtered "
        "segments, never averaged.",
    ),
    (
        "Respondent",
        "One valid response per employee and wave (the latest if an employee answered twice).",
    ),
    (
        "Segment",
        "Department, seniority and work mode of the employee's SCD2 version valid on the "
        "submission date (point-in-time), not the current one.",
    ),
    (
        "Driver score",
        "Average 1–5 answer to Q02–Q10, weighted by the number of valid answers; out-of-range "
        "answers are in the Silver quarantine and not counted.",
    ),
    (
        "Attrition %",
        "Leavers ÷ headcount × 100. Headcount = employees active on the wave's first day; "
        "leavers = those of them who left within 3 months after that day, split by churn type. "
        "The window is cut at the last processed day while it is still open.",
    ),
    (
        "Compa ratio",
        "Hourly rate ÷ median hourly rate of the same department and seniority, on Day 17 "
        "(2026-01-17, gold_employee_churn_features).",
    ),
    (
        "Churn by compa ratio",
        "Share of the employees active on Day 17 who left between 2026-01-18 and 2026-04-17 "
        "(label churned_within_quarter).",
    ),
]


@st.cache_data(ttl=60, show_spinner="Loading HR marts ...")
def load() -> tuple[pd.DataFrame, pd.DataFrame]:
    return (
        hm.prepare_enps(read_delta_table(ENPS_MART)),
        hm.prepare_churn(read_delta_table(CHURN_MART)),
    )


def _attrition_chart(table: pd.DataFrame, by: str, title: str):
    long = table.melt(
        id_vars=by, value_vars=["voluntary_pct", "involuntary_pct"], var_name="type",
        value_name="pct",
    )  # fmt: skip
    long["type"] = long["type"].map(
        {"voluntary_pct": "Voluntary", "involuntary_pct": "Involuntary"}
    )
    return px.bar(
        long, x=by, y="pct", color="type", barmode="stack", title=title,
        color_discrete_map=ATTRITION_COLORS, labels={by: "", "pct": "% of headcount", "type": ""},
    )  # fmt: skip


def render() -> None:
    st.subheader("HR, Attrition & eNPS Pulse")
    st.caption(f"Sources: `{ENPS_MART}`, `{CHURN_MART}` (Gold only).")
    with st.expander("How the HR KPIs are defined"):
        st.dataframe(
            pd.DataFrame(DEFINITIONS, columns=["KPI", "Definition"]),
            use_container_width=True,
            hide_index=True,
        )

    enps_df, churn_df = load()
    if enps_df.empty:
        st.info(
            "`gold_hr_enps_analytics` is not built yet or no pulse wave has started "
            "(run `build_hr_enps_analytics`; Wave 1 starts on 2026-01-09)."
        )
        comment_insights.render()
        return

    # --- filters ---------------------------------------------------------------------------
    all_waves = hm.waves(enps_df)
    c1, c2, c3, c4 = st.columns([1, 2, 2, 2])
    wave = c1.selectbox(
        "Wave", all_waves, index=len(all_waves) - 1, format_func=lambda w: f"Wave {w}",
        key="hr_wave",
    )  # fmt: skip
    deps = sorted(enps_df["department"].unique())
    sel_deps = c2.multiselect("Department", deps, default=[], placeholder="All", key="hr_dep")
    levels = sorted(enps_df["seniority_level"].unique())
    sel_levels = c3.multiselect("Seniority", levels, default=[], placeholder="All", key="hr_sen")
    modes = sorted(enps_df["work_mode"].unique())
    sel_modes = c4.multiselect("Work mode", modes, default=[], placeholder="All", key="hr_mode")
    segment = {
        "departments": sel_deps or None,
        "seniority_levels": sel_levels or None,
        "work_modes": sel_modes or None,
    }
    all_waves_view = hm.filter_frame(enps_df, **segment)
    view = hm.filter_frame(all_waves_view, survey_waves=[wave])

    # --- KPI tiles -----------------------------------------------------------------------------
    k = hm.kpis(view)
    t = st.columns(6)
    t[0].metric("eNPS", "–" if k["enps"] is None else f"{k['enps']:+.1f}")
    t[1].metric("Respondents", f"{k['respondents']:,}")
    t[2].metric("Promoters", "–" if k["promoters_pct"] is None else f"{k['promoters_pct']} %")
    t[3].metric("Detractors", "–" if k["detractors_pct"] is None else f"{k['detractors_pct']} %")
    t[4].metric(
        "Voluntary attrition",
        "–" if k["voluntary_attrition_pct"] is None else f"{k['voluntary_attrition_pct']} %",
    )
    t[5].metric(
        "Involuntary attrition",
        "–" if k["involuntary_attrition_pct"] is None else f"{k['involuntary_attrition_pct']} %",
    )
    if not view.empty:
        window_end = view["attrition_window_end"].iloc[0]
        complete = bool(view["attrition_window_complete"].iloc[0])
        st.caption(
            f"Attrition of the Wave {wave} cohort (headcount {k['headcount']:,}) counted until "
            f"{window_end}" + (" (full quarter)." if complete else " (quarter still open).")
        )

    # --- eNPS by department and wave --------------------------------------------------------------
    left, right = st.columns(2)
    dep_enps = hm.enps_by(view, "department")
    if not dep_enps.empty:
        fig = px.bar(
            dep_enps, x="enps", y="department", orientation="h",
            title=f"eNPS by department (Wave {wave})", hover_data=["respondents"],
            labels={"enps": "eNPS", "department": ""}, range_x=[-100, 100],
        )  # fmt: skip
        fig.update_yaxes(categoryorder="total ascending")
        left.plotly_chart(fig, use_container_width=True)
    pulse = hm.enps_by(all_waves_view, ["department", "survey_wave"])
    if not pulse.empty:
        pulse["wave"] = "Wave " + pulse["survey_wave"].astype(str)
        right.plotly_chart(
            px.bar(
                pulse, x="department", y="enps", color="wave", barmode="group",
                title="eNPS pulse: wave over wave", hover_data=["respondents"],
                labels={"department": "", "enps": "eNPS", "wave": ""},
            ),
            use_container_width=True,
        )  # fmt: skip

    # --- Q02-Q10 driver breakdown --------------------------------------------------------------
    st.markdown("#### Driver breakdown (Q02–Q10, scale 1–5)")
    drv = hm.drivers(all_waves_view, by="survey_wave").dropna(subset=["avg_score"])
    if drv.empty:
        st.info("No driver answers for the selected filters.")
    else:
        drv["wave"] = "Wave " + drv["survey_wave"].astype(str)
        st.plotly_chart(
            px.bar(
                drv, x="avg_score", y="driver", color="wave", barmode="group", orientation="h",
                title="Average driver score per wave", hover_data=["question_id", "answers"],
                labels={"avg_score": "Average score (1–5)", "driver": "", "wave": ""},
                range_x=[1, 5],
            ),
            use_container_width=True,
        )  # fmt: skip

    # --- attrition breakdown ---------------------------------------------------------------------
    st.markdown("#### Attrition breakdown")
    a1, a2, a3 = st.columns(3)
    by_dep = hm.attrition_by(view, "department")
    if not by_dep.empty:
        a1.plotly_chart(
            _attrition_chart(by_dep, "department", f"By department (Wave {wave} cohort)"),
            use_container_width=True,
        )
    by_mode = hm.attrition_by(view, "work_mode")
    if not by_mode.empty:
        a2.plotly_chart(
            _attrition_chart(by_mode, "work_mode", f"By work mode (Wave {wave} cohort)"),
            use_container_width=True,
        )
    churn_view = hm.filter_frame(churn_df, **segment)
    by_compa = hm.attrition_by_compa(churn_view)
    if by_compa.empty:
        a3.info("`gold_employee_churn_features` is not built yet (snapshot exists from Day 17).")
    else:
        a3.plotly_chart(
            _attrition_chart(by_compa, "compa_band", "By compa-ratio band (Day-17 cohort)"),
            use_container_width=True,
        )
        if not bool(churn_view["label_window_complete"].fillna(False).all()):
            a3.caption("The label quarter (until 2026-04-17) is not fully observed yet.")

    with st.expander("Segment table"):
        st.dataframe(
            view[
                ["department", "seniority_level", "work_mode", "respondent_count", "enps_score",
                 "headcount", "voluntary_attrition_rate", "involuntary_attrition_rate"]
            ].sort_values(["department", "seniority_level", "work_mode"]),
            use_container_width=True,
            hide_index=True,
        )  # fmt: skip

    st.divider()
    comment_insights.render()
