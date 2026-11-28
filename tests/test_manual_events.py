from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest

from leave_now.manual_events import parse_events
from leave_now.rules import decide
from leave_now.schemas import SchemaError

CASA = ZoneInfo("Africa/Casablanca")
NOW = datetime(2026, 11, 30, 7, 0, tzinfo=timezone.utc)


def one(**kw):
    ev = {"id": "c", "title": "Class", "start": "2026-11-30T09:00", "mode": "car",
          "destination": "EMSI", "usual_travel_minutes": 25}
    ev.update(kw)
    return {"events": [ev]}


def test_local_time_gets_the_app_timezone():
    (event, est), = parse_events(one(), CASA, NOW)
    assert event.start_time.tzinfo is not None and event.timezone == "Africa/Casablanca"
    assert event.event_id == "manual-c" and est.travel_time_seconds == 25 * 60


def test_usual_time_is_never_stale_and_name_is_enough():
    (event, est), = parse_events(one(), CASA, NOW)
    later = NOW + timedelta(minutes=50)      # estimate is 50 min "old"
    d = decide(event, est, [], later, buffer_minutes=10, stale_after_minutes=15,
               estimate_quality="scheduled")
    assert not d.is_stale and d.status != "unknown"


def test_no_travel_time_means_no_estimate():
    (_, est), = parse_events(one(usual_travel_minutes=None), CASA, NOW)
    assert est is None


def test_time_that_does_not_exist_is_rejected():
    with pytest.raises(SchemaError, match="does not exist"):
        parse_events(one(start="2026-03-29T02:30"), ZoneInfo("Europe/Paris"), NOW)


@pytest.mark.parametrize("bad, msg", [
    ({"mode": "plane"}, "mode"),
    ({"start": "monday 9am"}, "start must look like"),
    ({"usual_travel_minutes": -5}, "positive"),
    ({"id": ""}, "needs an"),
])
def test_bad_input_gives_a_clear_message(bad, msg):
    with pytest.raises(SchemaError, match=msg):
        parse_events(one(**bad), CASA, NOW)


def test_duplicate_ids_rejected():
    data = {"events": one()["events"] * 2}
    with pytest.raises(SchemaError, match="used twice"):
        parse_events(data, CASA, NOW)
