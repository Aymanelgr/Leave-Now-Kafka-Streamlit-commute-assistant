"""Versioned JSON message formats for the Leave Now Kafka topics.

Every Kafka message is an ENVELOPE (who sent it, when, how trustworthy)
wrapping a PAYLOAD (the actual data: an event, an estimate, ...).

Rules that prevent the classic bugs:
  * Every timestamp is timezone-aware ISO 8601, e.g. "2026-11-30T09:00:00+01:00".
    A datetime without an offset ("naive") is rejected immediately.
  * Durations are whole SECONDS (ints) - no "was that minutes or seconds?".
  * data_quality says honestly where the data came from.
  * schema_version lets us change the format later without breaking old messages.

Try it:  python -m leave_now.schemas
"""
from __future__ import annotations

import json
import uuid
from dataclasses import MISSING, asdict, dataclass, field, fields
from datetime import datetime, timezone
from typing import Any, ClassVar
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

SCHEMA_VERSION = 1

# Topic names live in one place so a typo can't creep in elsewhere.
TOPIC_CALENDAR_EVENTS = "calendar-events"
TOPIC_COMMUTE_UPDATES = "commute-updates"
TOPIC_ROUTE_ESTIMATES = "route-estimates"
TOPIC_COMMUTE_ALERTS = "commute-alerts"

DATA_QUALITIES = {"simulated", "scheduled", "estimated", "live"}
TRAVEL_MODES = {"bus", "car", "walk", "bike"}
EVENT_STATUSES = {"confirmed", "cancelled"}
UPDATE_KINDS = {"delay", "cancellation", "traffic", "cleared"}
ALERT_STATUSES = {"on_time", "at_risk", "late", "unknown"}


class SchemaError(ValueError):
    """A message is malformed. The consumer logs it and skips it - it never crashes."""


# ---------- time helpers ----------

def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def to_iso(dt: datetime, name: str = "datetime") -> str:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise SchemaError(f"{name} must have a timezone (got naive {dt!r})")
    return dt.isoformat()


def parse_iso(value: Any, name: str) -> datetime:
    if not isinstance(value, str):
        raise SchemaError(f"{name} must be an ISO 8601 string, got {type(value).__name__}")
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise SchemaError(f"{name} is not a valid ISO 8601 time: {value!r}") from exc
    if dt.tzinfo is None:
        raise SchemaError(f"{name} has no timezone offset: {value!r}")
    return dt


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise SchemaError(message)


# ---------- payloads (one per topic) ----------

@dataclass(frozen=True)
class _Payload:
    MESSAGE_TYPE: ClassVar[str] = ""
    TOPIC: ClassVar[str] = ""
    DATETIME_FIELDS: ClassVar[tuple[str, ...]] = ()

    def validate(self) -> None:  # overridden by each payload
        pass

    def to_dict(self) -> dict[str, Any]:
        data = asdict(self)
        for name in self.DATETIME_FIELDS:
            if data[name] is not None:
                data[name] = to_iso(data[name], name)
        return data

    @classmethod
    def from_dict(cls, data: dict[str, Any]):
        _require(isinstance(data, dict), "payload must be a JSON object")
        known = {f.name for f in fields(cls)}
        required = [f.name for f in fields(cls)
                    if f.default is MISSING and f.default_factory is MISSING]
        missing = [name for name in required if name not in data]
        _require(not missing, f"{cls.MESSAGE_TYPE}: missing fields {missing}")
        values = {k: v for k, v in data.items() if k in known}  # unknown fields are ignored
        for name in cls.DATETIME_FIELDS:
            if values.get(name) is not None:
                values[name] = parse_iso(values[name], name)
        obj = cls(**values)
        obj.validate()
        return obj


@dataclass(frozen=True)
class CalendarEvent(_Payload):
    """An upcoming event. Topic: calendar-events.
    Destination may be missing - that's a real case the engine must report, not crash on."""
    MESSAGE_TYPE: ClassVar[str] = "calendar_event"
    TOPIC: ClassVar[str] = TOPIC_CALENDAR_EVENTS
    DATETIME_FIELDS: ClassVar[tuple[str, ...]] = ("start_time",)

    event_id: str
    title: str                       # short label only, e.g. "Class" - no descriptions/attendees
    start_time: datetime
    timezone: str                    # IANA name, e.g. "Africa/Casablanca"
    travel_mode: str
    destination_label: str | None = None
    destination_lat: float | None = None
    destination_lon: float | None = None
    status: str = "confirmed"

    def validate(self) -> None:
        _require(bool(self.event_id), "event_id is required")
        _require(self.travel_mode in TRAVEL_MODES, f"travel_mode must be one of {sorted(TRAVEL_MODES)}")
        _require(self.status in EVENT_STATUSES, f"status must be one of {sorted(EVENT_STATUSES)}")
        try:
            ZoneInfo(self.timezone)
        except (ZoneInfoNotFoundError, ValueError) as exc:
            raise SchemaError(f"unknown timezone {self.timezone!r}") from exc
        _require((self.destination_lat is None) == (self.destination_lon is None),
                 "destination_lat and destination_lon must both be set or both be empty")
        if self.destination_lat is not None:
            _require(-90 <= self.destination_lat <= 90, "destination_lat out of range")
            _require(-180 <= self.destination_lon <= 180, "destination_lon out of range")

    @property
    def has_location(self) -> bool:
        # A name is enough when the user gives their own travel time;
        # a routing connector (Milestone 5) will additionally need coordinates.
        return bool(self.destination_label) or self.destination_lat is not None


@dataclass(frozen=True)
class RouteEstimate(_Payload):
    """How long the trip takes, measured at observed_at. Topic: route-estimates."""
    MESSAGE_TYPE: ClassVar[str] = "route_estimate"
    TOPIC: ClassVar[str] = TOPIC_ROUTE_ESTIMATES
    DATETIME_FIELDS: ClassVar[tuple[str, ...]] = ("observed_at",)

    event_id: str
    travel_mode: str
    travel_time_seconds: int
    observed_at: datetime            # when the estimate was made -> used to detect stale data
    distance_meters: int | None = None

    def validate(self) -> None:
        _require(bool(self.event_id), "event_id is required")
        _require(self.travel_mode in TRAVEL_MODES, f"travel_mode must be one of {sorted(TRAVEL_MODES)}")
        _require(isinstance(self.travel_time_seconds, int) and self.travel_time_seconds > 0,
                 "travel_time_seconds must be a positive integer")


@dataclass(frozen=True)
class CommuteUpdate(_Payload):
    """A disruption on top of the base estimate (delay, cancellation, traffic). Topic: commute-updates."""
    MESSAGE_TYPE: ClassVar[str] = "commute_update"
    TOPIC: ClassVar[str] = TOPIC_COMMUTE_UPDATES
    DATETIME_FIELDS: ClassVar[tuple[str, ...]] = ("observed_at",)

    event_id: str
    kind: str
    observed_at: datetime
    extra_delay_seconds: int = 0
    description: str = ""

    def validate(self) -> None:
        _require(bool(self.event_id), "event_id is required")
        _require(self.kind in UPDATE_KINDS, f"kind must be one of {sorted(UPDATE_KINDS)}")
        _require(isinstance(self.extra_delay_seconds, int) and self.extra_delay_seconds >= 0,
                 "extra_delay_seconds must be an integer >= 0")


@dataclass(frozen=True)
class CommuteAlert(_Payload):
    """The engine's decision for one event. Topic: commute-alerts."""
    MESSAGE_TYPE: ClassVar[str] = "commute_alert"
    TOPIC: ClassVar[str] = TOPIC_COMMUTE_ALERTS
    DATETIME_FIELDS: ClassVar[tuple[str, ...]] = ("decided_at", "leave_by", "eta")

    event_id: str
    status: str
    decided_at: datetime
    reasons: list[str] = field(default_factory=list)
    leave_by: datetime | None = None   # None when it can't be computed (e.g. no location)
    eta: datetime | None = None

    def validate(self) -> None:
        _require(self.status in ALERT_STATUSES, f"status must be one of {sorted(ALERT_STATUSES)}")
        _require(isinstance(self.reasons, list), "reasons must be a list")


PAYLOAD_TYPES: dict[str, type[_Payload]] = {
    cls.MESSAGE_TYPE: cls for cls in (CalendarEvent, RouteEstimate, CommuteUpdate, CommuteAlert)
}


# ---------- envelope ----------

@dataclass(frozen=True)
class Envelope:
    message_type: str
    source: str                      # "simulator", "manual", "openrouteservice", ...
    data_quality: str                # simulated | scheduled | estimated | live
    payload: _Payload
    scenario: str | None = None      # simulator only, e.g. "delay_at_risk"
    schema_version: int = SCHEMA_VERSION
    message_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    produced_at: datetime = field(default_factory=utc_now)

    @property
    def is_simulated(self) -> bool:
        return self.data_quality == "simulated"


def make_message(payload: _Payload, *, source: str, data_quality: str,
                 scenario: str | None = None) -> Envelope:
    payload.validate()
    _require(data_quality in DATA_QUALITIES, f"data_quality must be one of {sorted(DATA_QUALITIES)}")
    return Envelope(message_type=payload.MESSAGE_TYPE, source=source,
                    data_quality=data_quality, payload=payload, scenario=scenario)


def encode(envelope: Envelope) -> bytes:
    """Envelope -> JSON bytes ready for Kafka."""
    body = {
        "schema_version": envelope.schema_version,
        "message_type": envelope.message_type,
        "message_id": envelope.message_id,
        "produced_at": to_iso(envelope.produced_at, "produced_at"),
        "source": envelope.source,
        "data_quality": envelope.data_quality,
        "scenario": envelope.scenario,
        "payload": envelope.payload.to_dict(),
    }
    return json.dumps(body, ensure_ascii=False).encode("utf-8")


def decode(raw: bytes) -> Envelope:
    """JSON bytes from Kafka -> validated Envelope. Raises SchemaError if anything is wrong."""
    try:
        body = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise SchemaError(f"not valid JSON: {exc}") from exc
    _require(isinstance(body, dict), "message must be a JSON object")

    version = body.get("schema_version")
    _require(isinstance(version, int), "schema_version is missing")
    _require(version <= SCHEMA_VERSION,
             f"schema_version {version} is newer than this app supports ({SCHEMA_VERSION})")

    payload_cls = PAYLOAD_TYPES.get(body.get("message_type"))
    _require(payload_cls is not None, f"unknown message_type {body.get('message_type')!r}")

    data_quality = body.get("data_quality")
    _require(data_quality in DATA_QUALITIES, f"data_quality must be one of {sorted(DATA_QUALITIES)}")

    return Envelope(
        message_type=payload_cls.MESSAGE_TYPE,
        source=str(body.get("source", "unknown")),
        data_quality=data_quality,
        payload=payload_cls.from_dict(body.get("payload")),
        scenario=body.get("scenario"),
        schema_version=version,
        message_id=str(body.get("message_id", "")),
        produced_at=parse_iso(body.get("produced_at"), "produced_at"),
    )


if __name__ == "__main__":
    # Small demo: build one event, encode it, decode it back.
    tz = ZoneInfo("Africa/Casablanca")
    event = CalendarEvent(
        event_id="demo-1", title="Class", travel_mode="car",
        start_time=datetime(2026, 11, 30, 9, 0, tzinfo=tz), timezone="Africa/Casablanca",
        destination_label="EMSI Marrakech", destination_lat=31.6295, destination_lon=-8.0080,
    )
    msg = make_message(event, source="simulator", data_quality="simulated", scenario="demo")
    raw = encode(msg)
    print("Encoded message sent to Kafka:\n", json.dumps(json.loads(raw), indent=2, ensure_ascii=False))
    back = decode(raw)
    print("\nDecoded OK ->", back.message_type, "| simulated:", back.is_simulated,
          "| start in UTC:", back.payload.start_time.astimezone(timezone.utc).isoformat())
