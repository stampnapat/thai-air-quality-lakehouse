import sys
import types
from datetime import date

from notebook_loader import load_definitions


def _load_without_pandas():
    """07 imports pandas for createDataFrame; the planning functions do not need it.

    Stub it only while loading, so PySpark never sees the fake module.
    """
    if "pandas" in sys.modules:
        return load_definitions("07_backfill_open_meteo")
    sys.modules["pandas"] = types.ModuleType("pandas")
    try:
        return load_definitions("07_backfill_open_meteo")
    finally:
        del sys.modules["pandas"]


nb = _load_without_pandas()
END = date(2026, 12, 15)


def st(sid, last):
    return {"station_id": sid, "lat": 18.0, "lon": 99.0, "last_date": last}


def test_new_station_gets_full_history_while_others_continue():
    plan = nb["plan_fetch_ranges"]([st("old", date(2026, 12, 14)), st("new", None)], END)
    assert {k: [s["station_id"] for s in v] for k, v in plan.items()} == {
        "2026-12-13": ["old"],      # re-fetch the last 2 loaded days (13th, 14th)
        nb["FIRST_DATE"]: ["new"],  # never loaded -> from FIRST_DATE
    }


def test_up_to_date_station_still_refetches_overlap():
    plan = nb["plan_fetch_ranges"]([st("a", END)], END)
    assert list(plan) == ["2026-12-14"]


def test_start_override_applies_to_every_station():
    plan = nb["plan_fetch_ranges"]([st("a", date(2026, 12, 1)), st("b", None)], END,
                                   start_override="2026-06-01")
    assert list(plan) == ["2026-06-01"] and len(plan["2026-06-01"]) == 2


def test_nothing_to_fetch_when_start_after_end():
    assert nb["plan_fetch_ranges"]([st("a", date(2026, 12, 15))], date(2026, 12, 10)) == {}


def test_end_date_never_reaches_today_or_the_future():
    today = date(2026, 12, 16)
    assert nb["clamp_end_date"]("", today) == date(2026, 12, 15)
    assert nb["clamp_end_date"]("2026-12-20", today) == date(2026, 12, 15)  # forecasts
    assert nb["clamp_end_date"]("2026-06-30", today) == date(2026, 6, 30)
