"""SQLite storage: the engine WRITES here, the Streamlit UI only READS.

What is stored (and nothing more):
  events    : id, short title, start time, time zone, travel mode, destination LABEL,
              whether a location exists. Coordinates are NOT stored.
  decisions : the latest decision per event + which status was last alerted.
How long    : rows are deleted 24 h after the event's start (see purge_old).
"""
from __future__ import annotations

import json
import os
import sqlite3
from datetime import datetime, timedelta

from leave_now.rules import Decision
from leave_now.schemas import CalendarEvent, parse_iso, to_iso

RETENTION = timedelta(hours=24)

SCHEMA = """
CREATE TABLE IF NOT EXISTS events (
    event_id          TEXT PRIMARY KEY,
    title             TEXT NOT NULL,
    start_time        TEXT NOT NULL,      -- ISO 8601 with offset
    timezone          TEXT NOT NULL,
    travel_mode       TEXT NOT NULL,
    destination_label TEXT,
    has_location      INTEGER NOT NULL,
    event_status      TEXT NOT NULL,
    data_quality      TEXT NOT NULL,
    updated_at        TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS decisions (
    event_id             TEXT PRIMARY KEY REFERENCES events(event_id) ON DELETE CASCADE,
    status               TEXT NOT NULL,
    reasons              TEXT NOT NULL,   -- JSON list of strings
    leave_by             TEXT,
    eta                  TEXT,
    travel_seconds       INTEGER,
    margin_seconds       INTEGER,
    data_quality         TEXT,
    estimate_age_seconds INTEGER,
    is_stale             INTEGER NOT NULL,
    decided_at           TEXT NOT NULL,
    last_alert_status    TEXT,           -- duplicate guard that survives restarts
    last_alert_at        TEXT
);
"""


def connect(path: str) -> sqlite3.Connection:
    if path != ":memory:":
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    conn = sqlite3.connect(path, timeout=5)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")   # UI can read while the engine writes
    conn.execute("PRAGMA foreign_keys=ON")
    conn.executescript(SCHEMA)
    return conn


def connect_readonly(path: str) -> sqlite3.Connection:
    """For the UI: never creates tables, never writes (PRAGMA query_only)."""
    if not os.path.exists(path):
        raise FileNotFoundError(path)
    conn = sqlite3.connect(path, timeout=5)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA query_only=ON")
    return conn


def upsert_event(conn: sqlite3.Connection, ev: CalendarEvent, data_quality: str, now: datetime) -> None:
    conn.execute(
        """INSERT INTO events VALUES (?,?,?,?,?,?,?,?,?,?)
           ON CONFLICT(event_id) DO UPDATE SET
             title=excluded.title, start_time=excluded.start_time, timezone=excluded.timezone,
             travel_mode=excluded.travel_mode, destination_label=excluded.destination_label,
             has_location=excluded.has_location, event_status=excluded.event_status,
             data_quality=excluded.data_quality, updated_at=excluded.updated_at""",
        (ev.event_id, ev.title, to_iso(ev.start_time), ev.timezone, ev.travel_mode,
         ev.destination_label, int(ev.has_location), ev.status, data_quality, to_iso(now)),
    )
    conn.commit()


def last_alert_status(conn: sqlite3.Connection, event_id: str) -> str | None:
    row = conn.execute("SELECT last_alert_status FROM decisions WHERE event_id=?", (event_id,)).fetchone()
    return row["last_alert_status"] if row else None


def last_decision_status(conn: sqlite3.Connection, event_id: str) -> str | None:
    row = conn.execute("SELECT status FROM decisions WHERE event_id=?", (event_id,)).fetchone()
    return row["status"] if row else None


def save_decision(conn: sqlite3.Connection, d: Decision, now: datetime, alerted: bool) -> None:
    iso = lambda dt: to_iso(dt) if dt else None
    conn.execute(
        """INSERT INTO decisions VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
           ON CONFLICT(event_id) DO UPDATE SET
             status=excluded.status, reasons=excluded.reasons, leave_by=excluded.leave_by,
             eta=excluded.eta, travel_seconds=excluded.travel_seconds,
             margin_seconds=excluded.margin_seconds, data_quality=excluded.data_quality,
             estimate_age_seconds=excluded.estimate_age_seconds, is_stale=excluded.is_stale,
             decided_at=excluded.decided_at,
             last_alert_status=CASE WHEN ? THEN excluded.status ELSE decisions.last_alert_status END,
             last_alert_at=CASE WHEN ? THEN excluded.decided_at ELSE decisions.last_alert_at END""",
        (d.event_id, d.status, json.dumps(d.reasons, ensure_ascii=False), iso(d.leave_by), iso(d.eta),
         d.travel_seconds, d.margin_seconds, d.data_quality, d.estimate_age_seconds, int(d.is_stale),
         to_iso(now), d.status if alerted else None, to_iso(now) if alerted else None,
         alerted, alerted),
    )
    conn.commit()


def purge_old(conn: sqlite3.Connection, now: datetime) -> int:
    """Delete events (and their decisions) more than 24 h after they started."""
    cutoff = now - RETENTION
    old = [r["event_id"] for r in conn.execute("SELECT event_id, start_time FROM events")
           if parse_iso(r["start_time"], "start_time") < cutoff]
    conn.executemany("DELETE FROM events WHERE event_id=?", [(e,) for e in old])
    conn.commit()
    return len(old)


def upcoming(conn: sqlite3.Connection) -> list[sqlite3.Row]:
    """Events joined with their latest decision, soonest first (used by the UI)."""
    return conn.execute(
        """SELECT e.*, d.status, d.reasons, d.leave_by, d.eta, d.travel_seconds, d.margin_seconds,
                  d.data_quality AS estimate_quality, d.estimate_age_seconds, d.is_stale,
                  d.decided_at, d.last_alert_status, d.last_alert_at
           FROM events e LEFT JOIN decisions d USING(event_id)
           ORDER BY e.start_time"""
    ).fetchall()
