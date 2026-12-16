"""Pure pandas metrics for View 3 "CRM Client Engagement".

Source (Gold only): `gold/gold_client_engagement`, one row per
`(client_id, client_tier, event_type, event_date)`.

Averages are never averaged over rows: the latency of a selection is the pooled mean
`Σ(avg_api_latency_ms × event_count) / Σ event_count` over the `api_call` rows, so a filtered
view shows the true value. Percentages are recomputed from the filtered sums.
"""

from __future__ import annotations

from collections.abc import Iterable

import pandas as pd

VIP_CLIENT_ID = "VIP_CORP_001"
ENGAGEMENT_COLUMNS = (
    "client_id",
    "client_tier",
    "event_type",
    "event_date",
    "event_count",
    "avg_api_latency_ms",
    "critical_ticket_count",
    "pipeline_arr_delta_eur",
)
NUMERIC = ("event_count", "avg_api_latency_ms", "critical_ticket_count", "pipeline_arr_delta_eur")
TIER_ORDER = ("Enterprise", "Gold", "Silver", "Standard")


def pct(numerator: float, denominator: float) -> float | None:
    """`numerator / denominator x 100` rounded to 2 decimals; None if the denominator is 0/NaN."""
    if denominator is None or pd.isna(denominator) or denominator == 0:
        return None
    return round(float(numerator) / float(denominator) * 100, 2)


def prepare(raw: pd.DataFrame | None) -> pd.DataFrame:
    """Typed copy with exactly `ENGAGEMENT_COLUMNS` (an empty frame when the mart is missing)."""
    columns = list(ENGAGEMENT_COLUMNS)
    if raw is None or raw.empty:
        return pd.DataFrame({c: pd.Series(dtype="object") for c in columns})
    df = raw.copy()
    for col in columns:
        if col not in df.columns:
            df[col] = pd.NA
    for col in NUMERIC:
        df[col] = pd.to_numeric(df[col]).astype("float64")
    df["event_date"] = pd.to_datetime(df["event_date"]).dt.normalize()
    for col in ("client_id", "client_tier", "event_type"):
        df[col] = df[col].fillna("Unknown")
    return df[columns]


def date_bounds(df: pd.DataFrame) -> tuple[pd.Timestamp, pd.Timestamp] | None:
    if df.empty:
        return None
    return df["event_date"].min(), df["event_date"].max()


def filter_frame(
    df: pd.DataFrame,
    *,
    date_from: pd.Timestamp | None = None,
    date_to: pd.Timestamp | None = None,
    tiers: Iterable[str] | None = None,
    event_types: Iterable[str] | None = None,
    clients: Iterable[str] | None = None,
) -> pd.DataFrame:
    """Filter by event date (inclusive), client tier, event type and client."""
    mask = pd.Series(True, index=df.index)
    if date_from is not None:
        mask &= df["event_date"] >= pd.Timestamp(date_from)
    if date_to is not None:
        mask &= df["event_date"] <= pd.Timestamp(date_to)
    if tiers is not None:
        mask &= df["client_tier"].isin(list(tiers))
    if event_types is not None:
        mask &= df["event_type"].isin(list(event_types))
    if clients is not None:
        mask &= df["client_id"].isin(list(clients))
    return df[mask]


def _api_rows(df: pd.DataFrame) -> pd.DataFrame:
    return df[(df["event_type"] == "api_call") & df["avg_api_latency_ms"].notna()]


def weighted_latency(df: pd.DataFrame) -> float | None:
    """Pooled mean API latency (ms) of the selection, weighted by the number of API calls."""
    api = _api_rows(df)
    calls = api["event_count"].sum()
    if api.empty or calls == 0:
        return None
    return round(float((api["avg_api_latency_ms"] * api["event_count"]).sum() / calls), 2)


def vip_share_pct(df: pd.DataFrame, vip: str = VIP_CLIENT_ID) -> float | None:
    """Share of the selected events that belong to the VIP client, in %."""
    total = df["event_count"].sum()
    return pct(df.loc[df["client_id"] == vip, "event_count"].sum(), total)


def kpis(df: pd.DataFrame) -> dict[str, float | int | None]:
    """Headline KPIs over the (filtered) rows."""
    if df.empty:
        return {
            "events": 0, "api_calls": 0, "avg_api_latency_ms": None, "critical_tickets": 0,
            "pipeline_arr_delta_eur": 0.0, "clients": 0, "vip_share_pct": None,
        }  # fmt: skip
    return {
        "events": int(df["event_count"].sum()),
        "api_calls": int(_api_rows(df)["event_count"].sum()),
        "avg_api_latency_ms": weighted_latency(df),
        "critical_tickets": int(df["critical_ticket_count"].sum()),
        "pipeline_arr_delta_eur": round(float(df["pipeline_arr_delta_eur"].sum()), 2),
        "clients": int(df["client_id"].nunique()),
        "vip_share_pct": vip_share_pct(df),
    }


def volume_by_tier_and_type(df: pd.DataFrame) -> pd.DataFrame:
    """Events per `(client_tier, event_type)`, tiers in business order (Enterprise first)."""
    if df.empty:
        return pd.DataFrame(columns=["client_tier", "event_type", "event_count"])
    out = df.groupby(["client_tier", "event_type"], as_index=False)["event_count"].sum()
    rank = {t: i for i, t in enumerate(TIER_ORDER)}
    out["_rank"] = out["client_tier"].map(rank).fillna(len(rank))
    out = out.sort_values(["_rank", "event_type"]).drop(columns="_rank")
    return out.reset_index(drop=True)


def vip_vs_rest(df: pd.DataFrame, vip: str = VIP_CLIENT_ID) -> pd.DataFrame:
    """Events per `(client group, event_type)` where group is the VIP client or all others."""
    if df.empty:
        return pd.DataFrame(columns=["client_group", "event_type", "event_count"])
    grouped = df.assign(
        client_group=df["client_id"].where(df["client_id"] == vip, "All other clients")
    )
    out = grouped.groupby(["client_group", "event_type"], as_index=False)["event_count"].sum()
    return out.sort_values(["client_group", "event_type"]).reset_index(drop=True)


def latency_trend(df: pd.DataFrame) -> pd.DataFrame:
    """Per day: API calls and pooled mean latency (ms)."""
    api = _api_rows(df)
    if api.empty:
        return pd.DataFrame(columns=["event_date", "api_calls", "avg_api_latency_ms"])
    weighted = api.assign(_w=api["avg_api_latency_ms"] * api["event_count"])
    daily = weighted.groupby("event_date", as_index=False).agg(
        api_calls=("event_count", "sum"), _w=("_w", "sum")
    )
    daily["avg_api_latency_ms"] = (daily["_w"] / daily["api_calls"]).round(2)
    return daily.drop(columns="_w").sort_values("event_date").reset_index(drop=True)


def critical_ticket_trend(df: pd.DataFrame) -> pd.DataFrame:
    """Per day: support tickets, critical tickets and the critical share in %."""
    tickets = df[df["event_type"] == "support_ticket"]
    if tickets.empty:
        return pd.DataFrame(
            columns=["event_date", "tickets", "critical_tickets", "critical_share_pct"]
        )
    daily = tickets.groupby("event_date", as_index=False).agg(
        tickets=("event_count", "sum"), critical_tickets=("critical_ticket_count", "sum")
    )
    daily["critical_share_pct"] = [
        pct(c, t) for c, t in zip(daily["critical_tickets"], daily["tickets"], strict=True)
    ]
    return daily.sort_values("event_date").reset_index(drop=True)


def pipeline_by_tier(df: pd.DataFrame) -> pd.DataFrame:
    """Signed ARR pipeline change (contract renewals) per client tier."""
    renewals = df[df["event_type"] == "contract_renewal"]
    if renewals.empty:
        return pd.DataFrame(columns=["client_tier", "pipeline_arr_delta_eur"])
    out = renewals.groupby("client_tier", as_index=False)["pipeline_arr_delta_eur"].sum()
    rank = {t: i for i, t in enumerate(TIER_ORDER)}
    out["_rank"] = out["client_tier"].map(rank).fillna(len(rank))
    return out.sort_values("_rank").drop(columns="_rank").reset_index(drop=True)


def top_clients(df: pd.DataFrame, n: int = 10) -> pd.DataFrame:
    """The `n` busiest clients with events, API latency, critical tickets and pipeline."""
    columns = [
        "client_id", "client_tier", "events", "avg_api_latency_ms", "critical_tickets",
        "pipeline_arr_delta_eur",
    ]  # fmt: skip
    if df.empty:
        return pd.DataFrame(columns=columns)
    rows = []
    for (client, tier), part in df.groupby(["client_id", "client_tier"]):
        rows.append(
            {
                "client_id": client,
                "client_tier": tier,
                "events": int(part["event_count"].sum()),
                "avg_api_latency_ms": weighted_latency(part),
                "critical_tickets": int(part["critical_ticket_count"].sum()),
                "pipeline_arr_delta_eur": round(float(part["pipeline_arr_delta_eur"].sum()), 2),
            }
        )
    out = pd.DataFrame(rows, columns=columns)
    return out.sort_values("events", ascending=False).head(n).reset_index(drop=True)
