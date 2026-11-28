"""One-command end-to-end demo with automatic checks.

    python -m leave_now.demo           # guided: press Enter between scenarios
    python -m leave_now.demo --auto    # no pauses (quick self-check)

What it does:
  1. checks Kafka (starts it with "docker compose up -d" if needed) and creates the topics
  2. starts the engine (simulated-only, this run only) and the UI on http://localhost:8502
     using a separate database data/demo.db - your real events never appear
  3. sends each scenario, waits for the engine's decision in SQLite, prints PASS / FAIL
  4. Ctrl+C (or Enter at the end) stops everything it started
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import time
import webbrowser
from pathlib import Path

from leave_now.config import PROJECT_ROOT, load_settings
from leave_now.schemas import utc_now
from leave_now.simulator import build_scenario, publish

DEMO_DB = PROJECT_ROOT / "data" / "demo.db"
LOG_DIR = PROJECT_ROOT / "data"
UI_PORT = 8502

SCENARIOS = [
    ("normal", "on_time",
     "Class in 60 min by car, 20 min drive, fresh estimate.",
     "Leave by = start - 20 - 10 buffer -> 30 min to spare."),
    ("delay_at_risk", "at_risk",
     "Meeting in 40 min by bus, then a 15 min delay arrives on commute-updates.",
     "Needs 20 + 15 + 10 = 45 min, only 40 left -> leave now."),
    ("missing_location", "unknown",
     "Appointment with no destination.",
     "The engine refuses to guess and says what's missing."),
    ("stale_update", "at_risk",
     "Travel estimate is 40 min old (stale after 15).",
     "Old data can't confirm 'on time' -> flagged."),
    ("bus_cancelled", "at_risk",
     "Bus trip cancelled.",
     "No alternative route data -> we don't invent one."),
]


def say(text: str = "") -> None:
    print(text, flush=True)


def kafka_ready(bootstrap: str, timeout: float = 5) -> bool:
    from confluent_kafka.admin import AdminClient
    try:
        AdminClient({"bootstrap.servers": bootstrap, "log_level": 0}).list_topics(timeout=timeout)
        return True
    except Exception:
        return False


def ensure_kafka(bootstrap: str) -> bool:
    if kafka_ready(bootstrap):
        say("  Kafka is running.")
        return True
    if not shutil.which("docker"):
        say("  ! Kafka is not reachable and 'docker' was not found. Start Docker Desktop, then retry.")
        return False
    say("  Kafka not reachable - running: docker compose up -d")
    subprocess.run(["docker", "compose", "up", "-d"], cwd=PROJECT_ROOT, check=False)
    for _ in range(18):                           # up to ~90 s
        if kafka_ready(bootstrap):
            say("  Kafka is up.")
            return True
        time.sleep(5)
    say("  ! Kafka still not reachable. Check: docker compose ps / docker compose logs kafka")
    return False


def wait_for_status(db: Path, event_id: str, timeout: float = 20) -> sqlite3.Row | None:
    """Poll the demo database until the engine has decided on this event."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if db.exists():
            try:
                conn = sqlite3.connect(db, timeout=2)
                conn.row_factory = sqlite3.Row
                row = conn.execute("SELECT status, reasons, last_alert_status FROM decisions WHERE event_id=?",
                                   (event_id,)).fetchone()
                conn.close()
                if row is not None:
                    return row
            except sqlite3.Error:
                pass                               # engine may be creating the DB right now
        time.sleep(0.5)
    return None


def start_process(args: list[str], log_name: str, env: dict) -> subprocess.Popen:
    log = open(LOG_DIR / log_name, "w", encoding="utf-8")
    return subprocess.Popen([sys.executable, *args], cwd=PROJECT_ROOT, env=env,
                            stdout=log, stderr=subprocess.STDOUT)


def main() -> int:
    parser = argparse.ArgumentParser(description="Leave Now end-to-end demo")
    parser.add_argument("--auto", action="store_true", help="no pauses")
    parser.add_argument("--no-browser", action="store_true")
    args = parser.parse_args()
    pause = (lambda msg: None) if args.auto else (lambda msg: input(msg))

    settings = load_settings()
    say("=" * 64)
    say(" LEAVE NOW - end-to-end demo (all data below is SIMULATED)")
    say("=" * 64)

    say("\n[1/4] Kafka")
    if not ensure_kafka(settings.kafka_bootstrap_servers):
        return 1
    from leave_now.setup_topics import ensure_topics
    if not ensure_topics(settings.kafka_bootstrap_servers):
        return 1

    say("\n[2/4] Starting the engine and the UI (separate demo database)")
    for suffix in ("", "-wal", "-shm"):
        Path(str(DEMO_DB) + suffix).unlink(missing_ok=True)
    env = {**os.environ, "SQLITE_PATH": str(DEMO_DB), "PYTHONUNBUFFERED": "1"}
    procs = [
        start_process(["-m", "leave_now.engine", "--simulated-only", "--since", "now"],
                      "demo-engine.log", env),
        start_process(["-m", "streamlit", "run", "ui/app.py", "--server.port", str(UI_PORT),
                       "--server.headless", "true", "--browser.gatherUsageStats", "false"],
                      "demo-ui.log", env),
    ]
    url = f"http://localhost:{UI_PORT}"
    say(f"  Engine log: data/demo-engine.log   UI: {url}")
    time.sleep(4)                                   # let the engine join Kafka
    if not args.no_browser:
        webbrowser.open(url)

    results = []
    try:
        say("\n[3/4] Scenarios")
        for i, (name, expected, what, why) in enumerate(SCENARIOS, 1):
            say(f"\n--- Scenario {i}/{len(SCENARIOS)}: {name}")
            say(f"    Situation: {what}")
            say(f"    Expect:    {expected.upper()} - {why}")
            pause("    Press Enter to send it...")
            messages = build_scenario(name, utc_now(), settings.app_timezone.key)
            event_id = messages[0].payload.event_id
            if publish(messages, settings.kafka_bootstrap_servers, quiet=True):
                say("    ! Kafka did not confirm the messages")
                results.append((name, False)); continue
            row = wait_for_status(DEMO_DB, event_id)
            if row is None:
                say("    FAIL - no decision within 20 s (see data/demo-engine.log)")
                results.append((name, False)); continue
            ok = row["status"] == expected and row["last_alert_status"] == expected
            reasons = json.loads(row["reasons"])
            say(f"    {'PASS' if ok else 'FAIL'} - engine says {row['status'].upper()}: {'; '.join(reasons)}")
            results.append((name, ok))

        passed = sum(ok for _, ok in results)
        say(f"\n[4/4] Result: {passed}/{len(SCENARIOS)} scenarios behaved as expected.")
        say("  Also shown by the automated tests (python -m pytest -q): time passing,")
        say("  daylight-saving nights, restarts without duplicate alerts, API failures.")
        pause(f"\nThe UI stays open at {url}. Press Enter to stop the demo...")
        return 0 if passed == len(SCENARIOS) else 1
    except KeyboardInterrupt:
        say("\nInterrupted.")
        return 1
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            try:
                p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                p.kill()
        say("Demo stopped (Kafka keeps running; stop it with: docker compose stop).")


if __name__ == "__main__":
    sys.exit(main())
