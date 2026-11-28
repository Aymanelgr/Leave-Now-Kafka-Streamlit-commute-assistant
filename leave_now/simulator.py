"""Simulator: publishes clearly-labeled FAKE commute scenarios to Kafka.

Every message it sends has data_quality="simulated" and source="simulator",
so nothing downstream can mistake it for real data.

Usage (from the project folder, with the venv active):
    python -m leave_now.simulator --scenario normal
    python -m leave_now.simulator --scenario all
    python -m leave_now.simulator --scenario all --dry-run   # print only, no Kafka needed
"""
from __future__ import annotations

import argparse
import json
import sys
import uuid
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from leave_now.config import load_settings
from leave_now.schemas import (
    CalendarEvent, CommuteUpdate, Envelope, RouteEstimate,
    encode, make_message, utc_now,
)

# Demo destinations. Coordinates are APPROXIMATE and for demos only.
PLACES = {
    "emsi": ("EMSI Marrakech (demo)", 31.6295, -8.0080),
    "medina": ("Jemaa el-Fnaa (demo)", 31.6258, -7.9891),
}


def _event(scenario: str, title: str, start: datetime, mode: str, place: str | None,
           tz_name: str) -> CalendarEvent:
    label, lat, lon = PLACES[place] if place else (None, None, None)
    return CalendarEvent(
        event_id=f"sim-{scenario}-{uuid.uuid4().hex[:6]}",  # unique per run -> reruns don't collide
        title=title, start_time=start, timezone=tz_name, travel_mode=mode,
        destination_label=label, destination_lat=lat, destination_lon=lon,
    )


def build_scenario(name: str, now: datetime, tz_name: str) -> list[Envelope]:
    """Return the messages for one scenario, in the order they should be sent.

    Expected results below assume the default 10-minute safety buffer."""
    local_now = now.astimezone(ZoneInfo(tz_name))
    msgs: list[Envelope] = []

    def add(payload) -> None:
        msgs.append(make_message(payload, source="simulator", data_quality="simulated", scenario=name))

    if name == "normal":
        # Event in 60 min, 20 min drive, fresh estimate.
        # leave_by = start - 20 - 10 = now + 30 min  -> ON TIME
        ev = _event(name, "Class", local_now + timedelta(minutes=60), "car", "emsi", tz_name)
        add(ev)
        add(RouteEstimate(ev.event_id, "car", 20 * 60, now, distance_meters=7500))

    elif name == "delay_at_risk":
        # Event in 40 min by bus, 20 min trip, then a 15 min delay is reported.
        # 20 + 15 + 10 buffer = 45 min needed, only 40 left -> AT RISK / LATE
        ev = _event(name, "Meeting", local_now + timedelta(minutes=40), "bus", "medina", tz_name)
        add(ev)
        add(RouteEstimate(ev.event_id, "bus", 20 * 60, now))
        add(CommuteUpdate(ev.event_id, "delay", now, extra_delay_seconds=15 * 60,
                          description="Simulated: bus line running 15 min late"))

    elif name == "missing_location":
        # Event has no destination -> engine must say "can't compute", not guess.  -> UNKNOWN
        add(_event(name, "Appointment", local_now + timedelta(minutes=90), "car", None, tz_name))

    elif name == "stale_update":
        # Last estimate is 40 min old (stale after 15) -> engine must flag stale data.
        ev = _event(name, "Lab session", local_now + timedelta(minutes=50), "car", "emsi", tz_name)
        add(ev)
        add(RouteEstimate(ev.event_id, "car", 18 * 60, now - timedelta(minutes=40)))

    elif name == "bus_cancelled":
        # Bus trip cancelled -> no valid travel time any more.  -> AT RISK, reason: cancellation
        ev = _event(name, "Exam", local_now + timedelta(minutes=70), "bus", "emsi", tz_name)
        add(ev)
        add(RouteEstimate(ev.event_id, "bus", 25 * 60, now))
        add(CommuteUpdate(ev.event_id, "cancellation", now,
                          description="Simulated: scheduled bus cancelled"))
    else:
        raise ValueError(f"unknown scenario {name!r}")
    return msgs


SCENARIOS = ["normal", "delay_at_risk", "missing_location", "stale_update", "bus_cancelled"]


def _log(envelope: Envelope, note: str = "") -> None:
    # Only non-personal fields are logged: no titles, no coordinates.
    p = envelope.payload
    print(f"[SIMULATED] {envelope.scenario:<17} {p.TOPIC:<16} {envelope.message_type:<15} "
          f"event={p.event_id} {note}")


def publish(messages: list[Envelope], bootstrap: str, quiet: bool = False) -> int:
    from confluent_kafka import Producer  # imported here so --dry-run works without it

    failures = 0

    def on_delivery(err, msg) -> None:
        nonlocal failures
        if err is not None:
            failures += 1
            print(f"  ! delivery failed for {msg.topic()}: {err}", file=sys.stderr)

    producer = Producer({
        "bootstrap.servers": bootstrap,
        "client.id": "leave-now-simulator",
        "message.timeout.ms": 10000,   # give up after 10 s instead of retrying forever
        "acks": "all",
        "log_level": 2,                # hide the library's repeated reconnect noise; we report failures ourselves
    })
    for env in messages:
        producer.produce(
            env.payload.TOPIC,
            key=env.payload.event_id.encode(),   # same event -> same partition -> stays in order
            value=encode(env),
            on_delivery=on_delivery,
        )
        producer.poll(0)                         # lets delivery callbacks run
        if not quiet:
            _log(env)
    remaining = producer.flush(15)
    failures += remaining
    if failures:
        print("  ! Some messages were not confirmed. Is Kafka running? Try: docker compose ps",
              file=sys.stderr)
    return failures


def main() -> int:
    parser = argparse.ArgumentParser(description="Publish simulated commute scenarios.")
    parser.add_argument("--scenario", choices=SCENARIOS + ["all"], default="all")
    parser.add_argument("--dry-run", action="store_true", help="print messages, don't send")
    args = parser.parse_args()

    settings = load_settings()
    tz_name = settings.app_timezone.key
    names = SCENARIOS if args.scenario == "all" else [args.scenario]
    now = utc_now()
    messages = [m for n in names for m in build_scenario(n, now, tz_name)]

    if args.dry_run:
        for env in messages:
            _log(env, "(dry run, not sent)")
            print("   ", json.dumps(json.loads(encode(env))["payload"], ensure_ascii=False))
        return 0

    failures = publish(messages, settings.kafka_bootstrap_servers)
    print(f"Done: {len(messages) - failures}/{len(messages)} messages confirmed by Kafka.")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
