"""OpenRouteService (ORS) directions: travel time between two points.

* Uses OpenStreetMap road data. NO live traffic -> we label results "estimated".
* NO public transport routing -> bus is not supported here.
* Free key: https://openrouteservice.org (Standard plan: 2,000 directions/day, 40/minute).
* The key is sent in the Authorization header and is never logged.
"""
from __future__ import annotations

import json
import os
import urllib.error
import urllib.request

# HeiGIT moved all its APIs to api.heigit.org/<service>/<version>/ - the old host
# api.openrouteservice.org answers "410 Gone" since 2026-11-24. Override in .env if it moves again.
DEFAULT_BASE_URL = "https://api.heigit.org/openrouteservice"
API_PATH = "/v2/directions/{profile}/json"


def api_url(profile: str) -> str:
    base = os.getenv("ORS_BASE_URL", "").strip() or DEFAULT_BASE_URL
    return base.rstrip("/") + API_PATH.format(profile=profile)
PROFILES = {"car": "driving-car", "walk": "foot-walking", "bike": "cycling-regular"}


class RouteError(Exception):
    """kind: 'auth' (bad key - stop), 'rate_limit' (slow down), 'no_route', 'temporary', 'bad_response'."""

    def __init__(self, kind: str, message: str):
        super().__init__(message)
        self.kind = kind


def parse_response(body: bytes) -> tuple[int, int]:
    """ORS JSON -> (duration_seconds, distance_meters). Raises RouteError if malformed."""
    try:
        summary = json.loads(body)["routes"][0]["summary"]
        duration = float(summary["duration"])
        distance = float(summary.get("distance", 0))
    except (ValueError, KeyError, IndexError, TypeError) as exc:
        raise RouteError("bad_response", f"unexpected ORS response ({type(exc).__name__})") from exc
    if duration <= 0:
        raise RouteError("bad_response", "ORS returned a zero travel time (origin == destination?)")
    return round(duration), round(distance)


def fetch_route(origin: tuple[float, float], dest: tuple[float, float], mode: str, api_key: str,
                timeout: float = 10, opener=urllib.request.urlopen) -> tuple[int, int]:
    """origin/dest are (lat, lon). Returns (duration_seconds, distance_meters)."""
    if mode not in PROFILES:
        raise RouteError("no_route", f"ORS can't route mode {mode!r}")
    body = json.dumps({
        "coordinates": [[origin[1], origin[0]], [dest[1], dest[0]]],   # ORS wants [lon, lat]!
        "instructions": False,
        "geometry": False,                                             # we only need the summary
    }).encode()
    request = urllib.request.Request(
        api_url(PROFILES[mode]), data=body, method="POST",
        headers={"Authorization": api_key, "Content-Type": "application/json",
                 "Accept": "application/json"},
    )
    try:
        with opener(request, timeout=timeout) as response:
            return parse_response(response.read())
    except urllib.error.HTTPError as exc:
        if exc.code in (401, 403):
            raise RouteError("auth", "ORS rejected the API key (check ORS_API_KEY in .env)") from exc
        if exc.code == 429:
            raise RouteError("rate_limit", "ORS rate limit or daily quota reached") from exc
        if exc.code == 410:
            raise RouteError("auth", "ORS address is retired (HTTP 410) - check ORS_BASE_URL / HeiGIT announcements") from exc
        if exc.code in (400, 404):
            raise RouteError("no_route", f"ORS found no route (HTTP {exc.code}) - check the coordinates") from exc
        raise RouteError("temporary", f"ORS server error HTTP {exc.code}") from exc
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        raise RouteError("temporary", f"network problem reaching ORS ({type(exc).__name__})") from exc
