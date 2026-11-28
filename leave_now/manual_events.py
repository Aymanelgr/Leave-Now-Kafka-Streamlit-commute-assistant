"""Publish YOUR events from a private JSON file (Milestone 4, manual mode).

File: data/my_events.json  (data/ is ignored by git - your schedule stays private)
Template: my_events.example.json

Each event becomes:
  * a CalendarEvent                    -> calendar-events  (source="manual")
  * a RouteEstimate with your usual
    travel time, if you gave one       -> route-estimates  (data_quality="scheduled")

Edit the file and run again any time: same "id" = the event is updated, not duplicated.
Set "cancelled": true to cancel one.

    python -m leave_now.manual_events            # publish
    python -m leave_now.manual_events --dry-run  # just check the file
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

from leave_now.config import PROJECT_ROOT, load_settings
from leave_now.schemas import (
    TRAVEL_MODES, CalendarEvent, Envelope, RouteEstimate, SchemaError, make_message, utc_now,
)

DEFAULT_FILE = PROJECT_ROOT / "data" / "my_events.json"


def local_time(text: str, tz: ZoneInfo, where: str) -> datetime:
    """'2026-11-30T09:00' (local, no offset) -> aware datetime. Rejects times that
    don't exist because the clocks jumped forward that night."""
    try:
        naive = datetime.fromisoformat(text)
    except (TypeError, ValueError) as exc:
        raise SchemaError(f"{where}: start must look like 2026-11-30T09:00, got {text!r}") from exc
    if naive.tzinfo is not None:
        return naive                                   # an explicit offset is respected
    aware = naive.replace(tzinfo=tz)
    if aware.astimezone(timezone.utc).astimezone(tz).replace(tzinfo=None) != naive:
        raise SchemaError(f"{where}: {text} does not exist in {tz.key} (clock change that night)")
    return aware


def parse_events(data: dict, tz: ZoneInfo, now: datetime) -> list[tuple[CalendarEvent, RouteEstimate | None]]:
    if not isinstance(data, dict) or not isinstance(data.get("events"), list):
        raise SchemaError('file must look like {"events": [ ... ]}')
    out, seen = [], set()
    for i, raw in enumerate(data["events"], start=1):
        where = f"event #{i}"
        if not isinstance(raw, dict):
            raise SchemaError(f"{where}: must be an object")
        eid = str(raw.get("id", "")).strip()
        if not eid:
            raise SchemaError(f"{where}: needs an \"id\" (any unique name, e.g. \"class-monday\")")
        if eid in seen:
            raise SchemaError(f"{where}: id {eid!r} is used twice")
        seen.add(eid)
        where = f"event {eid!r}"
        mode = raw.get("mode", "car")
        if mode not in TRAVEL_MODES:
            raise SchemaError(f"{where}: mode must be one of {sorted(TRAVEL_MODES)}")
        event = CalendarEvent(
            event_id=f"manual-{eid}",
            title=str(raw.get("title") or "Event")[:40],        # short label only
            start_time=local_time(raw.get("start"), tz, where),
            timezone=tz.key,
            travel_mode=mode,
            destination_label=(raw.get("destination") or None),
            destination_lat=raw.get("destination_lat"),   # optional: needed for real routing
            destination_lon=raw.get("destination_lon"),
            status="cancelled" if raw.get("cancelled") else "confirmed",
        )
        try:
            event.validate()
        except SchemaError as exc:
            raise SchemaError(f"{where}: {exc}") from exc
        estimate = None
        minutes = raw.get("usual_travel_minutes")
        if minutes is not None:
            if not isinstance(minutes, (int, float)) or minutes <= 0:
                raise SchemaError(f"{where}: usual_travel_minutes must be a positive number")
            estimate = RouteEstimate(event.event_id, mode, int(round(minutes * 60)), now)
        out.append((event, estimate))
    return out


def to_messages(pairs) -> list[Envelope]:
    msgs = []
    for event, estimate in pairs:
        msgs.append(make_message(event, source="manual", data_quality="scheduled"))
        if estimate:
            msgs.append(make_message(estimate, source="manual", data_quality="scheduled"))
    return msgs


def main() -> int:
    parser = argparse.ArgumentParser(description="Publish your own events from a JSON file.")
    parser.add_argument("--file", type=Path, default=DEFAULT_FILE)
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()

    if not args.file.exists():
        print(f"! {args.file} not found. Copy my_events.example.json there and edit it.", file=sys.stderr)
        return 1
    settings = load_settings()
    try:
        pairs = parse_events(json.loads(args.file.read_text(encoding="utf-8")), settings.app_timezone, utc_now())
    except json.JSONDecodeError as exc:
        print(f"! {args.file.name} is not valid JSON: line {exc.lineno}: {exc.msg}", file=sys.stderr)
        return 1
    except SchemaError as exc:
        print(f"! {exc}", file=sys.stderr)
        return 1

    for event, estimate in pairs:
        start = event.start_time.astimezone(settings.app_timezone)
        travel = f"usual {estimate.travel_time_seconds // 60} min" if estimate else "NO travel time"
        print(f"[MANUAL] {event.event_id:<24} {start:%a %d %b %H:%M}  {event.travel_mode:<4} {travel}"
              + ("  (cancelled)" if event.status == "cancelled" else ""))
    messages = to_messages(pairs)
    if args.dry_run:
        print(f"File OK: {len(pairs)} event(s), {len(messages)} message(s). Nothing sent (dry run).")
        return 0

    from leave_now.simulator import publish   # reuse the same producer code
    failures = publish(messages, settings.kafka_bootstrap_servers, quiet=True)
    print(f"Done: {len(messages) - failures}/{len(messages)} messages confirmed by Kafka.")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
