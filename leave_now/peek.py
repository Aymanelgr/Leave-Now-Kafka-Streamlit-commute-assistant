"""Peek: read and decode every message on the Leave Now topics, then exit.

A learning/debug tool - your first Python CONSUMER. It uses a throwaway consumer
group and never commits offsets, so it never affects the real decision engine.

    python -m leave_now.peek
"""
from __future__ import annotations

import sys
import time
import uuid

from confluent_kafka import Consumer, KafkaError, KafkaException

from leave_now.config import load_settings
from leave_now.schemas import (
    SchemaError, TOPIC_CALENDAR_EVENTS, TOPIC_COMMUTE_ALERTS,
    TOPIC_COMMUTE_UPDATES, TOPIC_ROUTE_ESTIMATES, decode,
)

TOPICS = [TOPIC_CALENDAR_EVENTS, TOPIC_ROUTE_ESTIMATES, TOPIC_COMMUTE_UPDATES, TOPIC_COMMUTE_ALERTS]
IDLE_SECONDS = 5           # stop after this long with no new messages
JOIN_TIMEOUT_SECONDS = 30  # give up if Kafka never assigns us the topics


def main() -> int:
    settings = load_settings()
    consumer = Consumer({
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "group.id": f"peek-{uuid.uuid4().hex[:8]}",  # fresh group = start from the beginning
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "log_level": 2,  # hide reconnect noise; real errors still surface below
    })
    assigned = False

    def on_assign(_consumer, partitions) -> None:
        nonlocal assigned
        assigned = True

    consumer.subscribe(TOPICS, on_assign=on_assign)
    counts = {"ok": 0, "rejected": 0}
    started = time.monotonic()
    last_message = None  # idle timer starts only once Kafka has assigned us the topics
    try:
        while True:
            msg = consumer.poll(1.0)
            now = time.monotonic()
            if assigned and last_message is None:
                last_message = now
            if msg is None:
                if last_message is None and now - started > JOIN_TIMEOUT_SECONDS:
                    print(f"! Kafka didn't assign topics within {JOIN_TIMEOUT_SECONDS}s. "
                          "Is it running? Try: docker compose ps", file=sys.stderr)
                    break
                if last_message is not None and now - last_message >= IDLE_SECONDS:
                    break
                continue
            if msg.error():
                if msg.error().code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                    print(f"! topic missing: {msg.topic()} (create it - see README)", file=sys.stderr)
                    continue
                raise KafkaException(msg.error())
            last_message = now
            try:
                env = decode(msg.value())
            except SchemaError as exc:
                counts["rejected"] += 1
                print(f"  rejected  {msg.topic():<16} offset={msg.offset()}: {exc}")
                continue
            counts["ok"] += 1
            p = env.payload
            label = "[SIMULATED]" if env.is_simulated else f"[{env.data_quality.upper()}]"
            detail = ""
            if hasattr(p, "travel_time_seconds"):
                detail = f"travel={p.travel_time_seconds // 60} min observed={p.observed_at:%H:%M}"
            elif hasattr(p, "kind"):
                detail = f"kind={p.kind} +{p.extra_delay_seconds // 60} min"
            elif hasattr(p, "reasons"):
                detail = f"ALERT {p.status.upper()} - {p.reasons[-1] if p.reasons else ''}"
            elif hasattr(p, "start_time"):
                start = p.start_time.astimezone(settings.app_timezone)
                detail = f"start={start:%H:%M} mode={p.travel_mode} location={'yes' if p.has_location else 'MISSING'}"
            print(f"  {label} {msg.topic():<16} offset={msg.offset():<3} {p.event_id:<28} {detail}")
    finally:
        consumer.close()
    print(f"Read {counts['ok']} valid message(s), rejected {counts['rejected']}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
