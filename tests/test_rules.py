"""Tests for the decision rules.  Run:  python -m pytest -q"""
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest

from leave_now.rules import decide, needs_new_alert
from leave_now.schemas import CalendarEvent, CommuteUpdate, RouteEstimate

CASA = "Africa/Casablanca"
NOW = datetime(2026, 11, 30, 8, 0, tzinfo=timezone.utc)
RULES = dict(buffer_minutes=10, stale_after_minutes=15)


def event(start_in_min=60, located=True, tz=CASA, status="confirmed", start=None):
    start = start or NOW + timedelta(minutes=start_in_min)
    loc = dict(destination_label="EMSI", destination_lat=31.6, destination_lon=-8.0) if located else {}
    return CalendarEvent("e1", "Class", start.astimezone(ZoneInfo(tz)), tz, "car", status=status, **loc)


def estimate(minutes=20, age_min=0):
    return RouteEstimate("e1", "car", minutes * 60, NOW - timedelta(minutes=age_min))


def update(kind, delay_min=0, at_min=0):
    return CommuteUpdate("e1", kind, NOW + timedelta(minutes=at_min), extra_delay_seconds=delay_min * 60)


def test_normal_commute_is_on_time_with_exact_leave_by():
    d = decide(event(60), estimate(20), [], NOW, **RULES)
    assert d.status == "on_time"
    assert d.leave_by == NOW + timedelta(minutes=30)       # 60 - 20 - 10
    assert d.eta == NOW + timedelta(minutes=20)
    assert d.margin_seconds == 30 * 60


def test_delay_eating_the_buffer_is_at_risk():
    # 40 min left, need 20 + 15 + 10 = 45  -> past leave-by by 5 min, but still arrive before start
    d = decide(event(40), estimate(20), [update("delay", 15)], NOW, **RULES)
    assert d.status == "at_risk"
    assert d.leave_by == NOW - timedelta(minutes=5)


def test_arriving_after_start_is_late():
    d = decide(event(30), estimate(20), [update("delay", 15)], NOW, **RULES)  # eta = +35 > +30
    assert d.status == "late"


def test_exactly_at_leave_by_is_at_risk():
    d = decide(event(30), estimate(20), [], NOW, **RULES)   # leave_by == now
    assert d.status == "at_risk"


def test_missing_location_is_unknown_not_guessed():
    d = decide(event(located=False), estimate(), [], NOW, **RULES)
    assert d.status == "unknown" and d.leave_by is None
    assert "Destination is missing" in d.reasons[0]


def test_no_estimate_is_unknown():
    assert decide(event(), None, [], NOW, **RULES).status == "unknown"


def test_stale_estimate_cannot_confirm_on_time():
    d = decide(event(60), estimate(20, age_min=40), [], NOW, **RULES)
    assert d.is_stale and d.status == "at_risk"
    assert any("stale" in r for r in d.reasons)


def test_cancellation_does_not_invent_a_route():
    d = decide(event(60), estimate(), [update("cancellation")], NOW, **RULES)
    assert d.status == "at_risk" and d.leave_by is None
    assert any("No alternative route" in r for r in d.reasons)


def test_cleared_update_removes_earlier_delay():
    d = decide(event(60), estimate(20), [update("delay", 25, at_min=-5), update("cleared")], NOW, **RULES)
    assert d.travel_seconds == 20 * 60 and d.status == "on_time"


def test_latest_delay_replaces_older_one_no_double_counting():
    ups = [update("delay", 10, at_min=-10), update("delay", 5, at_min=-1)]
    assert decide(event(60), estimate(20), ups, NOW, **RULES).travel_seconds == 25 * 60


def test_hysteresis_holds_at_risk_on_tiny_improvement():
    # margin 2 min (< 3) after being at_risk -> stay at_risk
    d = decide(event(32), estimate(20), [], NOW, **RULES, previous_status="at_risk")
    assert d.status == "at_risk"


def test_hysteresis_releases_with_enough_margin():
    d = decide(event(40), estimate(20), [], NOW, **RULES, previous_status="at_risk")  # margin 10
    assert d.status == "on_time"


def test_event_already_started_is_late():
    assert decide(event(-5), estimate(), [], NOW, **RULES).status == "late"


def test_cancelled_event_is_unknown():
    assert decide(event(status="cancelled"), estimate(), [], NOW, **RULES).status == "unknown"


def test_daylight_saving_night_uses_real_elapsed_time():
    # Paris jumps 02:00 -> 03:00 on 2026-03-29. Event 03:30 local = 01:30 UTC.
    paris = ZoneInfo("Europe/Paris")
    start = datetime(2026, 3, 29, 3, 30, tzinfo=paris)
    now = datetime(2026, 3, 28, 23, 0, tzinfo=timezone.utc)
    ev = CalendarEvent("e1", "Early", start, "Europe/Paris", "car",
                       destination_label="X", destination_lat=1.0, destination_lon=1.0)
    est = RouteEstimate("e1", "car", 60 * 60, now)
    d = decide(ev, est, [], now, buffer_minutes=0, stale_after_minutes=15)
    # Real answer: 01:30 UTC - 1 h = 00:30 UTC = 01:30 Paris (winter time).
    # Naive wall-clock math would say 02:30 - a time that never existed that night.
    assert d.leave_by == datetime(2026, 3, 29, 0, 30, tzinfo=timezone.utc)
    assert d.leave_by.astimezone(paris).strftime("%H:%M") == "01:30"


def test_naive_now_is_rejected():
    with pytest.raises(ValueError):
        decide(event(), estimate(), [], datetime(2026, 11, 30, 8, 0), **RULES)


def test_alert_only_on_status_change():
    assert needs_new_alert(None, "on_time")
    assert not needs_new_alert("at_risk", "at_risk")
    assert needs_new_alert("on_time", "at_risk")
