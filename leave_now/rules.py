"""Decision rules: given an event + the latest commute data, decide when to leave.

PURE functions: no Kafka, no database, no clock. "now" is passed in.
That makes every rule deterministic and easy to test.

    travel   = latest route estimate + latest active delay
    leave_by = event_start - travel - safety_buffer
    eta      = now + travel            (arrival time if you leave right now)

    late     : eta > event_start        (even leaving now, you arrive late)
    at_risk  : now >= leave_by          (you are eating into your safety buffer)
    on_time  : otherwise
    unknown  : we can't compute honestly (no location, no estimate, event cancelled)

TIME ZONE RULE: all arithmetic is done in UTC. Python does "wall clock" math when
two datetimes share a zone, so 03:30 minus 1 h on a daylight-saving night could
give a time that never existed. Converting to UTC first avoids that.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

from leave_now.schemas import CalendarEvent, CommuteUpdate, RouteEstimate

HYSTERESIS_SECONDS = 3 * 60   # anti-flicker: need 3 min of margin to go back to "on time"
SEVERITY = {"on_time": 0, "unknown": 1, "at_risk": 2, "late": 3}


@dataclass(frozen=True)
class Decision:
    event_id: str
    status: str                          # on_time | at_risk | late | unknown
    reasons: list[str] = field(default_factory=list)
    leave_by: datetime | None = None     # UTC
    eta: datetime | None = None          # UTC, arrival if leaving now
    travel_seconds: int | None = None
    margin_seconds: int | None = None    # leave_by - now (negative = past leave-by)
    data_quality: str | None = None      # quality of the estimate used
    estimate_age_seconds: int | None = None
    is_stale: bool = False


def _utc(dt: datetime, name: str) -> datetime:
    if dt.tzinfo is None or dt.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")
    return dt.astimezone(timezone.utc)


def _hhmm(dt: datetime, tz: ZoneInfo) -> str:
    return dt.astimezone(tz).strftime("%H:%M")


def _mins(seconds: float) -> int:
    return round(seconds / 60)


def active_disruption(updates: list[CommuteUpdate]) -> tuple[CommuteUpdate | None, CommuteUpdate | None]:
    """Return (latest cancellation, latest delay/traffic) since the last 'cleared' update.

    'Latest wins' for delays: a new delay report REPLACES the old one (no double counting)."""
    ordered = sorted(updates, key=lambda u: u.observed_at)
    last_cleared = max((i for i, u in enumerate(ordered) if u.kind == "cleared"), default=-1)
    active = ordered[last_cleared + 1:]
    cancellation = next((u for u in reversed(active) if u.kind == "cancellation"), None)
    delay = next((u for u in reversed(active) if u.kind in ("delay", "traffic")), None)
    return cancellation, delay


def decide(
    event: CalendarEvent,
    estimate: RouteEstimate | None,
    updates: list[CommuteUpdate],
    now: datetime,
    *,
    buffer_minutes: int,
    stale_after_minutes: int,
    estimate_quality: str | None = None,
    previous_status: str | None = None,
) -> Decision:
    tz = ZoneInfo(event.timezone)
    now = _utc(now, "now")
    start = _utc(event.start_time, "event.start_time")
    base = dict(event_id=event.event_id)

    # 1. Cases where we refuse to guess
    if event.status == "cancelled":
        return Decision(**base, status="unknown", reasons=["Event was cancelled"])
    if now >= start:
        return Decision(**base, status="late", reasons=[f"Event already started at {_hhmm(start, tz)}"])
    if not event.has_location:
        return Decision(**base, status="unknown",
                        reasons=["Destination is missing - add a location to get a leave-by time"])
    if estimate is None:
        return Decision(**base, status="unknown", reasons=["No travel estimate received yet"])

    # 2. Freshness of the estimate
    observed = _utc(estimate.observed_at, "estimate.observed_at")
    age = (now - observed).total_seconds()
    # A fixed/usual travel time ("scheduled") isn't a measurement, so it can't go stale.
    is_stale = estimate_quality != "scheduled" and age > stale_after_minutes * 60
    common = dict(**base, data_quality=estimate_quality,
                  estimate_age_seconds=int(age), is_stale=is_stale)

    # 3. Disruptions
    cancellation, delay = active_disruption([u for u in updates if u.event_id == event.event_id])
    if cancellation is not None:
        # We have no alternative route data, so we do NOT invent one.
        why = cancellation.description or "trip cancelled"
        return Decision(**common, status="at_risk",
                        reasons=[f"Trip cancelled: {why}", "No alternative route available - plan another way"])

    extra = delay.extra_delay_seconds if delay else 0
    travel = estimate.travel_time_seconds + extra
    leave_by = start - timedelta(seconds=travel) - timedelta(minutes=buffer_minutes)
    eta = now + timedelta(seconds=travel)
    margin = (leave_by - now).total_seconds()

    reasons = [f"Travel {_mins(estimate.travel_time_seconds)} min"
               + (f" + {_mins(extra)} min {delay.kind}" if extra else "")
               + f" + {buffer_minutes} min buffer -> leave by {_hhmm(leave_by, tz)}"]

    # 4. Core rule
    if eta > start:
        status = "late"
        reasons.append(f"Leaving now you arrive {_hhmm(eta, tz)}, "
                       f"{_mins((eta - start).total_seconds())} min after the {_hhmm(start, tz)} start")
    elif now >= leave_by:
        status = "at_risk"
        reasons.append(f"Past your leave-by time by {_mins(-margin)} min - leave now")
    else:
        status = "on_time"
        reasons.append(f"{_mins(margin)} min to spare")

    # 5. Stale data can't confirm "on time"
    if is_stale:
        reasons.append(f"Travel estimate is {_mins(age)} min old (stale after {stale_after_minutes})")
        if status == "on_time":
            status = "at_risk"
            reasons.append("Can't confirm you're on time with stale data")

    # 6. Anti-flicker: don't drop back to on_time on a tiny improvement
    if (status == "on_time" and previous_status in ("at_risk", "late")
            and margin < HYSTERESIS_SECONDS):
        status = "at_risk"
        reasons.append(f"Holding 'at risk' until you have {HYSTERESIS_SECONDS // 60}+ min to spare")

    return Decision(**common, status=status, reasons=reasons, leave_by=leave_by, eta=eta,
                    travel_seconds=travel, margin_seconds=int(margin))


def needs_new_alert(previous_status: str | None, new_status: str) -> bool:
    """Publish an alert only when the status actually changes (prevents duplicates)."""
    return previous_status != new_status
