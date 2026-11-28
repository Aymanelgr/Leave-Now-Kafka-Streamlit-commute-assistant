"""Leave Now - Streamlit UI.

READ-ONLY: it reads the latest decisions from SQLite (written by the engine).
It never touches Kafka, so Streamlit's reruns can't steal or skip messages.

    streamlit run ui/app.py
"""
from __future__ import annotations

import json
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # so "leave_now" can be imported

import streamlit as st

from leave_now import store
from leave_now.config import load_settings
from leave_now.schemas import parse_iso

st.set_page_config(page_title="Leave Now", page_icon="🕒", layout="centered")
settings = load_settings()

STATUS = {
    "on_time": ("✅ On time", st.success),
    "at_risk": ("⚠️ At risk", st.warning),
    "late": ("⛔ Late", st.error),
    "unknown": ("❔ Can't tell", st.info),
    None: ("⏳ Waiting for the engine", st.info),
}
QUALITY = {
    "simulated": "🧪 Simulated - demo data, not real",
    "scheduled": "🗓️ Scheduled - your usual/timetable time, no live info",
    "estimated": "📐 Estimated - routing, no live traffic",
    "live": "📡 Live",
}
MODE = {"bus": "🚌 Bus", "car": "🚗 Car / taxi", "walk": "🚶 Walking", "bike": "🚲 Bicycle"}
ENGINE_SILENT_AFTER = timedelta(minutes=2)
SHOW_AFTER_START = timedelta(hours=1)


def local(iso: str | None, tz: ZoneInfo) -> str:
    return parse_iso(iso, "time").astimezone(tz).strftime("%H:%M") if iso else "-"


def minutes(seconds: float | None) -> str:
    return "-" if seconds is None else f"{round(seconds / 60)} min"


def event_card(row, now: datetime, headline: bool) -> None:
    tz = ZoneInfo(row["timezone"])
    quality = row["estimate_quality"] or row["data_quality"]
    where = row["destination_label"] or "⚠️ no destination set"

    if headline:
        st.subheader(f"{row['title']} · {local(row['start_time'], tz)}")
    st.caption(f"{where} · {MODE.get(row['travel_mode'], row['travel_mode'])} · "
               f"{QUALITY.get(quality, quality)}")

    label, box = STATUS.get(row["status"], STATUS[None])
    reasons = json.loads(row["reasons"]) if row["reasons"] else []
    box(f"**{label}**" + ("\n\n" + "\n".join(f"- {r}" for r in reasons) if reasons else ""))

    if row["leave_by"]:
        c1, c2, c3 = st.columns(3)
        c1.metric("Leave by", local(row["leave_by"], tz))
        c2.metric("Arrive if you leave now", local(row["eta"], tz))
        c3.metric("Travel time", minutes(row["travel_seconds"]))

    if row["estimate_quality"] == "scheduled":
        st.caption(f"Using your usual travel time (no live data) · times in {row['timezone']}")
    elif row["estimate_age_seconds"] is not None and row["decided_at"]:
        # age at decision time + time since that decision = age right now
        age = row["estimate_age_seconds"] + (now - parse_iso(row["decided_at"], "decided_at")).total_seconds()
        stale = " · **stale**" if age > settings.stale_after_minutes * 60 else ""
        st.caption(f"Travel estimate is {minutes(age)} old{stale} · times in {row['timezone']}")


@st.fragment(run_every="10s")
def dashboard() -> None:
    now = datetime.now(timezone.utc)
    try:
        conn = store.connect_readonly(settings.sqlite_path)
    except FileNotFoundError:
        st.info("No data yet. Start the engine:  `python -m leave_now.engine`")
        return
    try:
        rows = [r for r in store.upcoming(conn)
                if parse_iso(r["start_time"], "start_time") > now - SHOW_AFTER_START
                and r["event_status"] != "cancelled"]
    finally:
        conn.close()

    if not rows:
        st.info("No upcoming events. Send some demo events:  `python -m leave_now.simulator`")
        return

    decided = [parse_iso(r["decided_at"], "decided_at") for r in rows if r["decided_at"]]
    if not decided or now - max(decided) > ENGINE_SILENT_AFTER:
        st.error("The engine hasn't updated anything for over 2 minutes - is it running?  "
                 "`python -m leave_now.engine`")

    upcoming = [r for r in rows if parse_iso(r["start_time"], "start_time") >= now] or rows
    nxt = upcoming[0]
    if any((r["estimate_quality"] or r["data_quality"]) == "simulated" for r in rows):
        st.warning("🧪 **Demo mode** - events and travel times are simulated, not real.")

    st.markdown("#### Next event")
    event_card(nxt, now, headline=True)

    others = [r for r in rows if r["event_id"] != nxt["event_id"]]
    if others:
        st.markdown("#### Later")
        for r in others:
            tz = ZoneInfo(r["timezone"])
            label = STATUS.get(r["status"], STATUS[None])[0]
            with st.expander(f"{local(r['start_time'], tz)} · {r['title']} · {label}"):
                event_card(r, now, headline=False)

    st.caption(f"Safety buffer {settings.safety_buffer_minutes} min · "
               f"updated {datetime.now(settings.app_timezone):%H:%M:%S} · refreshes every 10 s")


st.title("🕒 Leave Now")
dashboard()
