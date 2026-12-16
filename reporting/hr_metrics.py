"""Pure pandas metrics for View 2 "HR, Attrition & eNPS Pulse".

Sources (Gold only):
- `gold/gold_hr_enps_analytics`: one row per `(department, seniority_level, work_mode,
  survey_wave)` with eNPS counts, Q02-Q10 driver averages + answer counts and the attrition of
  the headcount on the wave's first day within the following quarter;
- `gold/gold_employee_churn_features`: one row per employee active on Day 17 (2026-01-17) with
  `compa_ratio` and the label `churned_within_quarter`.

Ratios are always recomputed from the filtered counts (never averaged over rows): eNPS from
promoter / detractor / respondent counts, driver averages weighted by their answer counts,
attrition rates from leavers / headcount.
"""

from __future__ import annotations

from collections.abc import Iterable

import pandas as pd

DRIVERS: tuple[tuple[str, str, str], ...] = (
    ("Q02", "work_life_balance", "Work-life balance"),
    ("Q03", "compensation_fairness", "Compensation fairness"),
    ("Q04", "manager_support", "Manager support"),
    ("Q05", "career_growth", "Career growth"),
    ("Q06", "role_clarity", "Role clarity"),
    ("Q07", "team_collaboration", "Team collaboration"),
    ("Q08", "tools_and_processes", "Tools & processes"),
    ("Q09", "leadership_vision", "Leadership vision"),
    ("Q10", "recognition", "Recognition"),
)
SEGMENTS = ("department", "seniority_level", "work_mode")
AVG_COLUMNS = tuple(f"avg_{q.lower()}_{d}" for q, d, _ in DRIVERS)
COUNT_COLUMNS = tuple(f"answers_{q.lower()}_{d}" for q, d, _ in DRIVERS)
ENPS_COLUMNS = (
    *SEGMENTS,
    "survey_wave",
    "respondent_count",
    "promoter_count",
    "passive_count",
    "detractor_count",
    "enps_score",
    *AVG_COLUMNS,
    *COUNT_COLUMNS,
    "headcount",
    "voluntary_leavers",
    "involuntary_leavers",
    "voluntary_attrition_rate",
    "involuntary_attrition_rate",
    "attrition_window_end",
    "attrition_window_complete",
)
CHURN_COLUMNS = (
    "emp_id",
    *SEGMENTS,
    "compa_ratio",
    "churned_within_quarter",
    "label_churn_type",
    "label_window_end",
    "label_window_complete",
)
COUNTS = (
    "respondent_count",
    "promoter_count",
    "passive_count",
    "detractor_count",
    *COUNT_COLUMNS,
    "headcount",
    "voluntary_leavers",
    "involuntary_leavers",
)
FLOATS = ("enps_score", *AVG_COLUMNS, "voluntary_attrition_rate", "involuntary_attrition_rate")
COMPA_BANDS: tuple[tuple[str, float, float], ...] = (
    ("< 0.85", float("-inf"), 0.85),
    ("0.85–0.95", 0.85, 0.95),
    ("0.95–1.05", 0.95, 1.05),
    ("1.05–1.15", 1.05, 1.15),
    ("≥ 1.15", 1.15, float("inf")),
)


def pct(numerator: float, denominator: float) -> float | None:
    """`numerator / denominator x 100` rounded to 2 decimals; None if the denominator is 0/NaN."""
    if denominator is None or pd.isna(denominator) or denominator == 0:
        return None
    return round(float(numerator) / float(denominator) * 100, 2)


def enps(promoters: float, detractors: float, respondents: float) -> float | None:
    """eNPS = (% promoters − % detractors), −100 .. +100; None without respondents."""
    if respondents is None or pd.isna(respondents) or respondents == 0:
        return None
    return round((float(promoters) - float(detractors)) / float(respondents) * 100, 2)


def _as_date(values: pd.Series) -> pd.Series:
    """DuckDB may return DATE columns as timestamps; show them as plain dates."""
    return pd.to_datetime(values, errors="coerce").dt.date


def _empty(columns: Iterable[str]) -> pd.DataFrame:
    return pd.DataFrame({c: pd.Series(dtype="object") for c in columns})


def prepare_enps(raw: pd.DataFrame | None) -> pd.DataFrame:
    """Normalise types of `gold_hr_enps_analytics`; empty frame when the mart does not exist."""
    if raw is None or raw.empty:
        return _empty(ENPS_COLUMNS)
    df = raw.copy()
    for col in ENPS_COLUMNS:
        if col not in df.columns:
            df[col] = pd.NA
    for col in COUNTS:
        df[col] = pd.to_numeric(df[col]).fillna(0).astype("int64")
    for col in FLOATS:
        df[col] = pd.to_numeric(df[col]).astype("float64")
    df["survey_wave"] = pd.to_numeric(df["survey_wave"]).astype("int64")
    df["attrition_window_end"] = _as_date(df["attrition_window_end"])
    for col in SEGMENTS:
        df[col] = df[col].fillna("Unknown")
    return df[list(ENPS_COLUMNS)]


def prepare_churn(raw: pd.DataFrame | None) -> pd.DataFrame:
    """Normalise types of `gold_employee_churn_features` (only the columns View 2 reads)."""
    if raw is None or raw.empty:
        return _empty(CHURN_COLUMNS)
    df = raw.copy()
    for col in CHURN_COLUMNS:
        if col not in df.columns:
            df[col] = pd.NA
    df["compa_ratio"] = pd.to_numeric(df["compa_ratio"]).astype("float64")
    df["churned_within_quarter"] = (
        pd.to_numeric(df["churned_within_quarter"]).fillna(0).astype("int64")
    )
    df["label_window_end"] = _as_date(df["label_window_end"])
    for col in SEGMENTS:
        df[col] = df[col].fillna("Unknown")
    return df[list(CHURN_COLUMNS)]


def waves(df: pd.DataFrame) -> list[int]:
    return sorted(int(w) for w in df["survey_wave"].dropna().unique()) if not df.empty else []


def filter_frame(
    df: pd.DataFrame,
    *,
    survey_waves: Iterable[int] | None = None,
    departments: Iterable[str] | None = None,
    seniority_levels: Iterable[str] | None = None,
    work_modes: Iterable[str] | None = None,
) -> pd.DataFrame:
    """Filter by wave and segment; `None` means "all"."""
    mask = pd.Series(True, index=df.index)
    if survey_waves is not None and "survey_wave" in df:
        mask &= df["survey_wave"].isin(list(survey_waves))
    for col, values in (
        ("department", departments),
        ("seniority_level", seniority_levels),
        ("work_mode", work_modes),
    ):
        if values is not None and col in df:
            mask &= df[col].isin(list(values))
    return df[mask]


def kpis(df: pd.DataFrame) -> dict[str, float | int | None]:
    """Headline KPIs of the (filtered) rows; use one wave so cohorts are not counted twice."""
    s = {c: int(df[c].sum()) if not df.empty else 0 for c in COUNTS}
    return {
        "respondents": s["respondent_count"],
        "enps": enps(s["promoter_count"], s["detractor_count"], s["respondent_count"]),
        "promoters_pct": pct(s["promoter_count"], s["respondent_count"]),
        "passives_pct": pct(s["passive_count"], s["respondent_count"]),
        "detractors_pct": pct(s["detractor_count"], s["respondent_count"]),
        "headcount": s["headcount"],
        "voluntary_attrition_pct": pct(s["voluntary_leavers"], s["headcount"]),
        "involuntary_attrition_pct": pct(s["involuntary_leavers"], s["headcount"]),
    }


def enps_by(df: pd.DataFrame, by: str | list[str]) -> pd.DataFrame:
    """eNPS per group (e.g. `department` or `["department", "survey_wave"]`)."""
    keys = [by] if isinstance(by, str) else list(by)
    columns = [*keys, "respondents", "promoters", "detractors", "enps"]
    if df.empty:
        return pd.DataFrame(columns=columns)
    g = df.groupby(keys, as_index=False)[
        ["respondent_count", "promoter_count", "detractor_count"]
    ].sum()
    g = g[g["respondent_count"] > 0].rename(
        columns={
            "respondent_count": "respondents",
            "promoter_count": "promoters",
            "detractor_count": "detractors",
        }
    )
    g["enps"] = [
        enps(p, d, r)
        for p, d, r in zip(g["promoters"], g["detractors"], g["respondents"], strict=True)
    ]
    return g[columns].sort_values(keys).reset_index(drop=True)


def drivers(df: pd.DataFrame, by: str | None = None) -> pd.DataFrame:
    """Average score (1-5) per driver, weighted by the answer counts; optionally per `by`."""
    columns = [*([by] if by else []), "question_id", "driver", "avg_score", "answers"]
    rows: list[dict[str, object]] = []
    if df.empty:
        return pd.DataFrame(columns=columns)
    groups = df.groupby(by) if by else [(None, df)]
    for key, part in groups:
        for (question_id, _, label), avg_col, cnt_col in zip(
            DRIVERS, AVG_COLUMNS, COUNT_COLUMNS, strict=True
        ):
            answers = int(part[cnt_col].sum())
            total = float((part[avg_col].fillna(0) * part[cnt_col]).sum())
            row: dict[str, object] = {
                "question_id": question_id,
                "driver": label,
                "avg_score": round(total / answers, 2) if answers else None,
                "answers": answers,
            }
            if by:
                row[by] = key
            rows.append(row)
    return pd.DataFrame(rows, columns=columns)


def attrition_by(df: pd.DataFrame, by: str) -> pd.DataFrame:
    """Voluntary / involuntary attrition % of the wave cohort per group."""
    columns = [
        by,
        "headcount",
        "voluntary_leavers",
        "involuntary_leavers",
        "voluntary_pct",
        "involuntary_pct",
    ]
    if df.empty:
        return pd.DataFrame(columns=columns)
    g = df.groupby(by, as_index=False)[
        ["headcount", "voluntary_leavers", "involuntary_leavers"]
    ].sum()
    g = g[g["headcount"] > 0]
    g["voluntary_pct"] = [
        pct(v, h) for v, h in zip(g["voluntary_leavers"], g["headcount"], strict=True)
    ]
    g["involuntary_pct"] = [
        pct(i, h) for i, h in zip(g["involuntary_leavers"], g["headcount"], strict=True)
    ]
    return g[columns].sort_values(by).reset_index(drop=True)


def compa_band(value: float | None) -> str:
    """Band label of a compa ratio (`no rate` when missing)."""
    if value is None or pd.isna(value):
        return "no rate"
    for label, low, high in COMPA_BANDS:
        if low <= value < high:
            return label
    return "no rate"


def attrition_by_compa(churn: pd.DataFrame) -> pd.DataFrame:
    """Share of the Day-17 cohort that left within the quarter, per compa-ratio band."""
    columns = ["compa_band", "employees", "voluntary", "involuntary", "voluntary_pct",
               "involuntary_pct", "churn_pct"]  # fmt: skip
    order = [label for label, _, _ in COMPA_BANDS] + ["no rate"]
    if churn.empty:
        return pd.DataFrame(columns=columns)
    df = churn.assign(
        compa_band=churn["compa_ratio"].map(compa_band),
        voluntary=(
            churn["churned_within_quarter"].eq(1) & churn["label_churn_type"].eq("voluntary")
        ).astype("int64"),
        involuntary=(
            churn["churned_within_quarter"].eq(1) & churn["label_churn_type"].eq("involuntary")
        ).astype("int64"),
    )
    g = df.groupby("compa_band", as_index=False).agg(
        employees=("emp_id", "count"),
        voluntary=("voluntary", "sum"),
        involuntary=("involuntary", "sum"),
        churned=("churned_within_quarter", "sum"),
    )
    g["voluntary_pct"] = [pct(v, e) for v, e in zip(g["voluntary"], g["employees"], strict=True)]
    g["involuntary_pct"] = [
        pct(i, e) for i, e in zip(g["involuntary"], g["employees"], strict=True)
    ]
    g["churn_pct"] = [pct(c, e) for c, e in zip(g["churned"], g["employees"], strict=True)]
    g["compa_band"] = pd.Categorical(g["compa_band"], categories=order, ordered=True)
    g = g.sort_values("compa_band").reset_index(drop=True)
    g["compa_band"] = g["compa_band"].astype(str)
    return g[columns]
