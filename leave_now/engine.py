"""Decision engine: the ONLY Kafka consumer of the app.

    Kafka (calendar-events, route-estimates, commute-updates)
        -> keep latest state per event (in memory)
        -> rules.decide()  after each burst of messages AND every 30 s (time passing changes status!)
        -> SQLite (latest decision, read by the UI)
        -> commute-alerts topic, only when the status CHANGES

On start-up it re-reads the topics from the beginning to rebuild its state:
the Kafka log is the source of truth. Already-sent alerts are remembered in
SQLite, so a restart does not send duplicates.

    python -m leave_now.engine          (Ctrl+C to stop)
"""
from __future__ import annotations

import sqlite3
import sys
import time
from datetime import datetime, timedelta

from leave_now import store
from leave_now.config import load_settings
from leave_now.rules import Decision, decide, needs_new_alert
from leave_now.schemas import (
    CalendarEvent, CommuteAlert, CommuteUpdate, Envelope, RouteEstimate, SchemaError,
    TOPIC_CALENDAR_EVENTS, TOPIC_COMMUTE_UPDATES, TOPIC_ROUTE_ESTIMATES,
    decode, make_message, parse_iso, utc_now,
)

INPUT_TOPICS = [TOPIC_CALENDAR_EVENTS, TOPIC_ROUTE_ESTIMATES, TOPIC_COMMUTE_UPDATES]
TICK_SECONDS = 30
IGNORE_AFTER_START = timedelta(hours=1)   # stop re-evaluating events that started > 1 h ago


def _tag(quality: str | None) -> str:
    return "[SIMULATED]" if quality == "simulated" else f"[{(quality or 'unknown').upper()}]"


class Engine:
    """All the logic, no Kafka - so it can be tested with plain Python."""

    def __init__(self, conn: sqlite3.Connection, buffer_minutes: int, stale_after_minutes: int,
                 simulated_only: bool = False, since: datetime | None = None):
        self.conn = conn
        self.simulated_only = simulated_only   # demo: never show real/personal events
        self.since = since                     # demo: ignore messages produced before this
        self.buffer_minutes = buffer_minutes
        self.stale_after_minutes = stale_after_minutes
        self.events: dict[str, tuple[CalendarEvent, str]] = {}
        self.estimates: dict[str, tuple[RouteEstimate, str]] = {}
        self.updates: dict[str, list[CommuteUpdate]] = {}

    def handle(self, env: Envelope, now: datetime) -> str | None:
        """Store one incoming message. Returns the affected event_id."""
        if self.simulated_only and env.data_quality != "simulated":
            return None
        if self.since is not None and env.produced_at < self.since:
            return None
        p = env.payload
        if isinstance(p, CalendarEvent):
            self.events[p.event_id] = (p, env.data_quality)    # newer version replaces older
            store.upsert_event(self.conn, p, env.data_quality, now)
        elif isinstance(p, RouteEstimate):
            old = self.estimates.get(p.event_id)
            if old is None or p.observed_at >= old[0].observed_at:  # ignore out-of-order older ones
                self.estimates[p.event_id] = (p, env.data_quality)
        elif isinstance(p, CommuteUpdate):
            self.updates.setdefault(p.event_id, []).append(p)
        else:
            return None
        return p.event_id

    def evaluate(self, event_id: str, now: datetime) -> Envelope | None:
        """Decide for one event, save it, and return an alert message if the status changed."""
        if event_id not in self.events:
            return None          # estimate/update arrived before its event: wait for the event
        event, event_quality = self.events[event_id]
        if now - event.start_time > IGNORE_AFTER_START:
            return None
        est = self.estimates.get(event_id)
        decision = decide(
            event, est[0] if est else None, self.updates.get(event_id, []), now,
            buffer_minutes=self.buffer_minutes, stale_after_minutes=self.stale_after_minutes,
            estimate_quality=est[1] if est else None,
            previous_status=store.last_decision_status(self.conn, event_id),
        )
        alert = needs_new_alert(store.last_alert_status(self.conn, event_id), decision.status)
        store.save_decision(self.conn, decision, now, alerted=alert)
        if not alert:
            return None
        # Quality of an alert = the weakest input it relied on; simulated wins if any is simulated.
        quality = "simulated" if "simulated" in (event_quality, est and est[1]) else (est[1] if est else event_quality)
        return make_message(
            CommuteAlert(event_id, decision.status, now, decision.reasons, decision.leave_by, decision.eta),
            source="engine", data_quality=quality,
        )

    def evaluate_all(self, now: datetime) -> list[Envelope]:
        alerts = [a for eid in list(self.events) if (a := self.evaluate(eid, now))]
        if store.purge_old(self.conn, now):
            cutoff = now - store.RETENTION
            for eid in [e for e, (ev, _) in self.events.items() if ev.start_time < cutoff]:
                self.events.pop(eid); self.estimates.pop(eid, None); self.updates.pop(eid, None)
        return alerts


def log_alert(env: Envelope) -> None:
    a = env.payload
    # No titles or locations in logs - event id + status + reason only.
    print(f"{_tag(env.data_quality)} ALERT {a.event_id}: {a.status.upper()} - {'; '.join(a.reasons)}")


def run() -> int:
    import argparse

    from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, Producer

    parser = argparse.ArgumentParser(description="Leave Now decision engine")
    parser.add_argument("--simulated-only", action="store_true",
                        help="ignore real events (used by the demo, keeps personal data off screen)")
    parser.add_argument("--since", help="ignore messages produced before this ISO time, or 'now'")
    args = parser.parse_args()
    since = utc_now() if args.since == "now" else (parse_iso(args.since, "--since") if args.since else None)

    settings = load_settings()
    conn = store.connect(settings.sqlite_path)
    engine = Engine(conn, settings.safety_buffer_minutes, settings.stale_after_minutes,
                    simulated_only=args.simulated_only, since=since)

    consumer = Consumer({
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "group.id": "leave-now-engine",
        "enable.auto.commit": False,      # we rebuild from the start each time instead
        "auto.offset.reset": "earliest",
        "log_level": 2,
    })
    producer = Producer({"bootstrap.servers": settings.kafka_bootstrap_servers,
                         "client.id": "leave-now-engine", "log_level": 2})

    def from_beginning(c, partitions):
        for p in partitions:
            p.offset = OFFSET_BEGINNING
        c.assign(partitions)

    def publish(alerts: list[Envelope]) -> None:
        from leave_now.schemas import encode
        for env in alerts:
            producer.produce(env.payload.TOPIC, key=env.payload.event_id.encode(), value=encode(env))
            log_alert(env)
        producer.poll(0)

    consumer.subscribe(INPUT_TOPICS, on_assign=from_beginning)
    print(f"Engine running. Buffer {settings.safety_buffer_minutes} min, stale after "
          f"{settings.stale_after_minutes} min, DB {settings.sqlite_path}. Ctrl+C to stop.")
    last_tick = 0.0
    dirty: set[str] = set()   # events with new data, decided once the burst of messages is over
    try:
        while True:
            msg = consumer.poll(1.0)
            now = utc_now()
            if msg is None and dirty:
                # Quiet moment: decide once per changed event (debounce). This avoids a
                # throw-away "unknown - no estimate yet" alert between an event and its estimate.
                publish([a for eid in sorted(dirty) if (a := engine.evaluate(eid, now))])
                dirty.clear()
            if msg is not None:
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        print(f"! Kafka error: {msg.error()}", file=sys.stderr)
                else:
                    try:
                        env = decode(msg.value())
                    except SchemaError as exc:
                        print(f"! skipped bad message {msg.topic()}@{msg.offset()}: {exc}", file=sys.stderr)
                    else:
                        if (eid := engine.handle(env, now)):
                            dirty.add(eid)
            if time.monotonic() - last_tick >= TICK_SECONDS:
                publish(engine.evaluate_all(now))   # time passing can change a status
                dirty.clear()
                last_tick = time.monotonic()
    except KeyboardInterrupt:
        print("\nStopping engine...")
    finally:
        consumer.close()
        producer.flush(5)
        conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(run())
