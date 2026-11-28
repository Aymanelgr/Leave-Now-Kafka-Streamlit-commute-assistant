"""OpenRouteService connector + poller logic, with a FAKE server (no key, no network)."""
import io
import json
import urllib.error
from datetime import datetime, timedelta, timezone

import pytest

from leave_now.connectors.ors import RouteError, fetch_route, parse_response
from leave_now.route_poller import due_events
from leave_now.schemas import CalendarEvent

ORIGIN, DEST = (31.63, -8.00), (31.60, -7.99)
GOOD = json.dumps({"routes": [{"summary": {"distance": 7512.3, "duration": 1083.6}}]}).encode()


class FakeResponse(io.BytesIO):
    def __enter__(self): return self
    def __exit__(self, *a): return False


def opener_returning(body=None, http_code=None, network=False, seen=None):
    def opener(request, timeout):
        if seen is not None:
            seen.append(request)
        if network:
            raise urllib.error.URLError("no internet")
        if http_code:
            raise urllib.error.HTTPError(request.full_url, http_code, "err", {}, None)
        return FakeResponse(body)
    return opener


def test_parses_duration_and_distance():
    assert parse_response(GOOD) == (1084, 7512)


def test_request_uses_lon_lat_order_header_key_and_right_profile():
    seen = []
    fetch_route(ORIGIN, DEST, "walk", "SECRET", opener=opener_returning(GOOD, seen=seen))
    req = seen[0]
    assert req.full_url == "https://api.heigit.org/openrouteservice/v2/directions/foot-walking/json"
    assert req.get_header("Authorization") == "SECRET"
    assert "SECRET" not in req.full_url                          # key never in the URL
    assert json.loads(req.data)["coordinates"] == [[-8.00, 31.63], [-7.99, 31.60]]


@pytest.mark.parametrize("code, kind", [(401, "auth"), (403, "auth"), (429, "rate_limit"),
                                        (404, "no_route"), (500, "temporary"), (503, "temporary")])
def test_http_errors_become_clear_kinds(code, kind):
    with pytest.raises(RouteError) as err:
        fetch_route(ORIGIN, DEST, "car", "k", opener=opener_returning(http_code=code))
    assert err.value.kind == kind


def test_network_failure_is_temporary():
    with pytest.raises(RouteError) as err:
        fetch_route(ORIGIN, DEST, "car", "k", opener=opener_returning(network=True))
    assert err.value.kind == "temporary"


@pytest.mark.parametrize("body", [b"not json", b"{}", b'{"routes": []}',
                                  b'{"routes": [{"summary": {"duration": 0}}]}'])
def test_malformed_responses_are_rejected(body):
    with pytest.raises(RouteError) as err:
        fetch_route(ORIGIN, DEST, "car", "k", opener=opener_returning(body))
    assert err.value.kind == "bad_response"


def test_bus_is_not_routed():
    with pytest.raises(RouteError):
        fetch_route(ORIGIN, DEST, "bus", "k", opener=opener_returning(GOOD))


NOW = datetime(2026, 11, 30, 7, 0, tzinfo=timezone.utc)


def ev(eid, start_in_h=1.0, mode="car", coords=True, status="confirmed"):
    loc = dict(destination_label="X", destination_lat=31.6, destination_lon=-8.0) if coords else {}
    return CalendarEvent(eid, "t", NOW + timedelta(hours=start_in_h), "UTC", mode, status=status, **loc)


def test_due_events_selection_rules():
    events = {e.event_id: e for e in [
        ev("soon", 1), ev("later", 3), ev("too-far", 8), ev("past", -1),
        ev("bus", 1, mode="bus"), ev("no-coords", 1, coords=False), ev("cancelled", 1, status="cancelled"),
    ]}
    assert [e.event_id for e in due_events(events, {}, NOW)] == ["soon", "later"]


def test_refresh_interval_respected():
    events = {"soon": ev("soon")}
    assert due_events(events, {"soon": NOW - timedelta(minutes=5)}, NOW) == []
    assert len(due_events(events, {"soon": NOW - timedelta(minutes=10)}, NOW)) == 1


def test_retired_host_is_not_used_and_410_stops_cleanly(monkeypatch):
    monkeypatch.delenv("ORS_BASE_URL", raising=False)
    seen = []
    fetch_route(ORIGIN, DEST, "car", "k", opener=opener_returning(GOOD, seen=seen))
    assert "api.openrouteservice.org" not in seen[0].full_url
    with pytest.raises(RouteError) as err:
        fetch_route(ORIGIN, DEST, "car", "k", opener=opener_returning(http_code=410))
    assert err.value.kind == "auth"          # poller stops with a clear message instead of retrying


def test_base_url_can_be_overridden(monkeypatch):
    monkeypatch.setenv("ORS_BASE_URL", "http://localhost:8082/ors/")
    seen = []
    fetch_route(ORIGIN, DEST, "bike", "k", opener=opener_returning(GOOD, seen=seen))
    assert seen[0].full_url == "http://localhost:8082/ors/v2/directions/cycling-regular/json"
