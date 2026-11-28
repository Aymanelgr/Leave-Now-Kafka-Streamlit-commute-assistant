"""Route poller: real travel-time ESTIMATES from OpenRouteService.

    calendar-events (Kafka) -> which events need a route?
        -> ORS directions (your saved origin -> event destination)
        -> route-estimates (Kafka), data_quality="estimated", source="openrouteservice"

It is a SECOND, independent consumer of calendar-events (its own consumer group),
so it sees every event without taking anything away from the engine.

Rules:
  * only confirmed events with coordinates, starting within the next LOOKAHEAD hours
  * car / walk / bike only (ORS has no public transport)
  * each event refreshed every REFRESH minutes (< the 15 min "stale" limit)
  * at most one request every MIN_GAP seconds; pauses after a rate-limit answer
  * a failed request never crashes the poller: the estimate simply goes stale,
    and the engine/UI then say so

    python -m leave_now.route_poller        (needs ORS_API_KEY, ORIGIN_LAT, ORIGIN_LON in .env)
"""
from __future__ import annotations

import os
import sys
import time
from datetime import datetime, timedelta

from leave_now.config import load_settings
from leave_now.connectors.ors import PROFILES, RouteError, fetch_route
from leave_now.schemas import (
    TOPIC_CALENDAR_EVENTS, CalendarEvent, RouteEstimate, SchemaError, decode, encode,
    make_message, utc_now,
)

LOOKAHEAD = timedelta(hours=6)
REFRESH = timedelta(minutes=10)
MIN_GAP_SECONDS = 2.0            # <= 30 requests/minute (limit is 40)
RATE_LIMIT_PAUSE = timedelta(minutes=2)


def due_events(events: dict[str, CalendarEvent], last_fetch: dict[str, datetime],
               now: datetime) -> list[CalendarEvent]:
    """Which events need a fresh estimate right now? Soonest first. Pure function (tested)."""
    due = []
    for ev in events.values():
        if (ev.status != "confirmed" or ev.travel_mode not in PROFILES
                or ev.destination_lat is None):
            continue
        if not (now < ev.start_time <= now + LOOKAHEAD):
            continue
        last = last_fetch.get(ev.event_id)
        if last is None or now - last >= REFRESH:
            due.append(ev)
    return sorted(due, key=lambda e: e.start_time)


def run() -> int:
    from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, Producer

    settings = load_settings()
    api_key = os.getenv("ORS_API_KEY", "").strip()
    if not api_key:
        print("! ORS_API_KEY is empty in .env - get a free key at https://openrouteservice.org", file=sys.stderr)
        return 1
    if settings.origin_lat is None or settings.origin_lon is None:
        print("! Set ORIGIN_LAT and ORIGIN_LON in .env (your saved starting point).", file=sys.stderr)
        return 1
    origin = (settings.origin_lat, settings.origin_lon)

    consumer = Consumer({"bootstrap.servers": settings.kafka_bootstrap_servers,
                         "group.id": "leave-now-route-poller", "enable.auto.commit": False,
                         "auto.offset.reset": "earliest", "log_level": 2})
    producer = Producer({"bootstrap.servers": settings.kafka_bootstrap_servers,
                         "client.id": "leave-now-route-poller", "log_level": 2})

    def from_beginning(c, partitions):
        for p in partitions:
            p.offset = OFFSET_BEGINNING
        c.assign(partitions)

    consumer.subscribe([TOPIC_CALENDAR_EVENTS], on_assign=from_beginning)
    events: dict[str, CalendarEvent] = {}
    last_fetch: dict[str, datetime] = {}
    warned_bus: set[str] = set()
    paused_until = utc_now()
    last_request = 0.0
    requests_today, day = 0, utc_now().date()
    print(f"Route poller running (ORS, from {settings.origin_label}). Refresh every "
          f"{int(REFRESH.total_seconds() // 60)} min for events in the next "
          f"{int(LOOKAHEAD.total_seconds() // 3600)} h. Ctrl+C to stop.")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is not None and not msg.error():
                try:
                    env = decode(msg.value())
                except SchemaError as exc:
                    print(f"! skipped bad calendar message: {exc}", file=sys.stderr)
                else:
                    ev = env.payload
                    if isinstance(ev, CalendarEvent) and env.data_quality != "simulated":
                        events[ev.event_id] = ev       # simulated events keep their fake estimates
                        if ev.travel_mode == "bus" and ev.event_id not in warned_bus:
                            warned_bus.add(ev.event_id)
                            print(f"  {ev.event_id}: bus -> no ORS transit routing, keeping your usual time")
            elif msg is not None and msg.error().code() != KafkaError._PARTITION_EOF:
                print(f"! Kafka error: {msg.error()}", file=sys.stderr)

            now = utc_now()
            if now.date() != day:
                requests_today, day = 0, now.date()
            if now < paused_until:
                continue
            for ev in due_events(events, last_fetch, now)[:1]:   # one request per loop turn
                if time.monotonic() - last_request < MIN_GAP_SECONDS:
                    break
                last_request = time.monotonic()
                last_fetch[ev.event_id] = now                     # also on failure: retry after REFRESH
                requests_today += 1
                try:
                    seconds, meters = fetch_route(origin, (ev.destination_lat, ev.destination_lon),
                                                  ev.travel_mode, api_key)
                except RouteError as exc:
                    print(f"! {ev.event_id}: {exc}", file=sys.stderr)
                    if exc.kind == "auth":
                        return 1
                    if exc.kind == "rate_limit":
                        paused_until = now + RATE_LIMIT_PAUSE
                        print(f"  pausing requests until {paused_until.astimezone(settings.app_timezone):%H:%M}")
                    continue
                estimate = RouteEstimate(ev.event_id, ev.travel_mode, seconds, now, distance_meters=meters)
                env = make_message(estimate, source="openrouteservice", data_quality="estimated")
                producer.produce(estimate.TOPIC, key=ev.event_id.encode(), value=encode(env))
                producer.poll(0)
                print(f"[ESTIMATED] {ev.event_id}: {ev.travel_mode} {round(seconds / 60)} min, "
                      f"{meters / 1000:.1f} km  (requests today: {requests_today})")
    except KeyboardInterrupt:
        print("\nStopping route poller...")
    finally:
        consumer.close()
        producer.flush(5)
    return 0


if __name__ == "__main__":
    sys.exit(run())
