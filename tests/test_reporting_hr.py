"""Unit tests for View 2 metrics (`reporting/hr_metrics.py`).

Pure pandas; skipped in the Spark container (it does not mount `reporting/`), run in CI and
locally with `uv run pytest tests/test_reporting_hr.py`.
"""

from __future__ import annotations

import pytest

pd = pytest.importorskip("pandas")
hm = pytest.importorskip("reporting.hr_metrics")


def _row(dept, sen, mode, wave, resp, prom, pas, det, q02=None, n02=0, head=0, vol=0, invol=0):
    return {
        "department": dept, "seniority_level": sen, "work_mode": mode, "survey_wave": wave,
        "respondent_count": resp, "promoter_count": prom, "passive_count": pas,
        "detractor_count": det, "avg_q02_work_life_balance": q02,
        "answers_q02_work_life_balance": n02, "headcount": head, "voluntary_leavers": vol,
        "involuntary_leavers": invol, "attrition_window_end": pd.Timestamp("2026-04-08"),
        "attrition_window_complete": True,
    }  # fmt: skip


@pytest.fixture()
def enps_df():
    raw = pd.DataFrame(
        [
            _row("Data", "Mid", "Remote", 1, 4, 3, 1, 0, q02=4.0, n02=4, head=10, vol=1),
            _row("Data", "Senior", "Onsite", 1, 1, 0, 0, 1, q02=1.0, n02=1, head=5, invol=1),
            _row("Sales", "Mid", "Remote", 1, 0, 0, 0, 0, head=5, vol=2),
            _row("Data", "Mid", "Remote", 2, 2, 0, 1, 1, q02=2.0, n02=2, head=9),
            _row(None, None, None, 2, 1, 1, 0, 0),
        ]
    )
    return hm.prepare_enps(raw)


def test_prepare_missing_marts():
    assert hm.prepare_enps(None).empty and hm.prepare_churn(None).empty
    assert hm.kpis(hm.prepare_enps(None))["enps"] is None
    assert hm.enps_by(hm.prepare_enps(None), "department").empty
    assert hm.drivers(hm.prepare_enps(None)).empty
    assert hm.attrition_by_compa(hm.prepare_churn(None)).empty


def test_prepare_fills_unknown_segments_and_missing_driver_columns(enps_df):
    assert set(hm.ENPS_COLUMNS) == set(enps_df.columns)
    assert enps_df.loc[4, "department"] == "Unknown"
    assert enps_df["answers_q10_recognition"].sum() == 0
    assert str(enps_df.loc[0, "attrition_window_end"]) == "2026-04-08"  # no " 00:00:00"
    assert hm.waves(enps_df) == [1, 2]


def test_kpis_recompute_enps_and_attrition_from_counts(enps_df):
    wave1 = hm.filter_frame(enps_df, survey_waves=[1])
    k = hm.kpis(wave1)
    # 3 promoters, 1 detractor of 5 respondents -> (3 - 1) / 5 = +40 (not the mean of 75 / -100)
    assert (k["respondents"], k["enps"]) == (5, 40.0)
    assert (k["promoters_pct"], k["detractors_pct"]) == (60.0, 20.0)
    assert (k["headcount"], k["voluntary_attrition_pct"], k["involuntary_attrition_pct"]) == (
        20,
        15.0,
        5.0,
    )


def test_filter_and_enps_by_group(enps_df):
    data = hm.filter_frame(enps_df, departments=["Data"], work_modes=["Remote"])
    assert set(data["survey_wave"]) == {1, 2}
    by_dep = hm.enps_by(hm.filter_frame(enps_df, survey_waves=[1]), "department")
    assert by_dep["department"].tolist() == ["Data"]  # Sales had no respondents
    assert by_dep.loc[0, "enps"] == 40.0
    pulse = hm.enps_by(enps_df, ["department", "survey_wave"])
    assert pulse.set_index(["department", "survey_wave"]).loc[("Data", 2), "enps"] == -50.0


def test_drivers_are_weighted_by_answer_counts(enps_df):
    wave1 = hm.drivers(hm.filter_frame(enps_df, survey_waves=[1]))
    q02 = wave1.set_index("question_id").loc["Q02"]
    assert (q02["avg_score"], q02["answers"]) == (3.4, 5)  # (4 x 4 + 1 x 1) / 5
    assert pd.isna(wave1.set_index("question_id").loc["Q10", "avg_score"])
    per_wave = hm.drivers(enps_df, by="survey_wave").set_index(["survey_wave", "question_id"])
    assert per_wave.loc[(2, "Q02"), "avg_score"] == 2.0


def test_attrition_by_group(enps_df):
    by_mode = hm.attrition_by(hm.filter_frame(enps_df, survey_waves=[1]), "work_mode")
    remote = by_mode.set_index("work_mode").loc["Remote"]
    assert (remote["headcount"], remote["voluntary_pct"], remote["involuntary_pct"]) == (
        15,
        20.0,
        0.0,
    )


def test_compa_bands_and_churn_by_band():
    assert [hm.compa_band(v) for v in (0.5, 0.85, 1.0, 1.149, 1.15, None)] == [
        "< 0.85",
        "0.85–0.95",
        "0.95–1.05",
        "1.05–1.15",
        "≥ 1.15",
        "no rate",
    ]
    churn = hm.prepare_churn(
        pd.DataFrame(
            {
                "emp_id": ["E1", "E2", "E3", "E4"],
                "department": ["Data", "Data", "Sales", None],
                "compa_ratio": [0.8, 0.82, 1.2, None],
                "churned_within_quarter": [1, 0, 1, 0],
                "label_churn_type": ["voluntary", None, "involuntary", None],
            }
        )
    )
    table = hm.attrition_by_compa(churn).set_index("compa_band")
    assert table.index.tolist() == ["< 0.85", "≥ 1.15", "no rate"]
    assert (table.loc["< 0.85", "employees"], table.loc["< 0.85", "voluntary_pct"]) == (2, 50.0)
    assert table.loc["≥ 1.15", "involuntary_pct"] == 100.0
    assert table.loc["no rate", "churn_pct"] == 0.0
