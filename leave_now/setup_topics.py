"""Create the four Leave Now topics. Safe to run any number of times.

    python -m leave_now.setup_topics
"""
from __future__ import annotations

import sys

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from leave_now.config import load_settings
from leave_now.schemas import (
    TOPIC_CALENDAR_EVENTS, TOPIC_COMMUTE_ALERTS, TOPIC_COMMUTE_UPDATES, TOPIC_ROUTE_ESTIMATES,
)

TOPICS = [TOPIC_CALENDAR_EVENTS, TOPIC_COMMUTE_UPDATES, TOPIC_ROUTE_ESTIMATES, TOPIC_COMMUTE_ALERTS]


def main() -> int:
    return 0 if ensure_topics(load_settings().kafka_bootstrap_servers) else 1


def ensure_topics(bootstrap: str) -> bool:
    admin = AdminClient({"bootstrap.servers": bootstrap, "log_level": 2})
    # Single local broker -> 1 partition, replication factor 1
    futures = admin.create_topics([NewTopic(t, num_partitions=1, replication_factor=1) for t in TOPICS],
                                  request_timeout=15)
    failed = False
    for topic, future in futures.items():
        try:
            future.result()
            print(f"created         {topic}")
        except KafkaException as exc:
            err = exc.args[0]
            if err.code() == KafkaError.TOPIC_ALREADY_EXISTS:
                print(f"already exists  {topic}")
            else:
                failed = True
                print(f"FAILED          {topic}: {err.str()}  (is Kafka running? docker compose ps)",
                      file=sys.stderr)
    return not failed


if __name__ == "__main__":
    sys.exit(main())
