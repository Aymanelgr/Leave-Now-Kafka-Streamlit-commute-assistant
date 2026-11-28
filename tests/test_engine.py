"""Engine tests without Kafka: feed simulator messages straight into Engine."""
from datetime import timedelta

from leave_now import store
from leave_now.engine import Engine
from leave_now.schemas import decode, encode, utc_now
from leave_now.simulator import SCENARIOS, build_scenario

EXPECTED = {"normal": "on_time", "delay_at_risk": "at_risk", "missing_location": "unknown",
            "stale_update": "at_risk", "bus_cancelled": "at_risk"}


def all_messages(now):
    # decode(encode(...)) = the same path a message takes through Kafka
    return [decode(encode(m)) for n in SCENARIOS for m in build_scenario(n, now, "Africa/Casablanca")]


def feed(engine, now):
    """Like the real loop: take in the whole burst, then decide once."""
    for env in all_messages(now):
        engine.handle(env, now)
    return engine.evaluate_all(now)


def test_each_scenario_lands_in_sqlite_with_expected_status():
    conn = store.connect(":memory:")
    now = utc_now()
    feed(Engine(conn, 10, 15), now)
    rows = store.upcoming(conn)
    got = {r["event_id"].split("-")[1]: r["status"] for r in rows}
    assert got == EXPECTED
    assert all(r["data_quality"] == "simulated" for r in rows)


def test_alerts_are_not_duplicated_on_reevaluation():
    conn = store.connect(":memory:")
    now = utc_now()
    engine = Engine(conn, 10, 15)
    first = feed(engine, now)
    assert first and all(a.is_simulated for a in first)
    assert engine.evaluate_all(now + timedelta(seconds=30)) == []   # nothing changed -> no alerts


def test_one_alert_per_event_on_first_run():
    alerts = feed(Engine(store.connect(":memory:"), 10, 15), utc_now())
    assert len(alerts) == len(SCENARIOS)


def test_restart_replay_does_not_resend_alerts(tmp_path):
    now = utc_now()
    msgs = all_messages(now)
    e1 = Engine(store.connect(str(tmp_path / "r.db")), 10, 15)
    for m in msgs: e1.handle(m, now)
    first = e1.evaluate_all(now)
    e2 = Engine(store.connect(str(tmp_path / "r.db")), 10, 15)   # "restart": replay the same log
    for m in msgs: e2.handle(m, now)
    assert len(first) == len(SCENARIOS) and e2.evaluate_all(now) == []


def test_time_passing_changes_status_without_new_messages():
    conn = store.connect(":memory:")
    now = utc_now()
    engine = Engine(conn, 10, 15)
    for env in build_scenario("normal", now, "Africa/Casablanca"):    # leave_by = now + 30 min
        engine.handle(env, now)
    assert [a.payload.status for a in engine.evaluate_all(now)] == ["on_time"]
    later = now + timedelta(minutes=31)
    alerts = engine.evaluate_all(later)
    statuses = {a.payload.status for a in alerts}
    assert "at_risk" in statuses        # (estimate is also stale by then - both push to at_risk)


def test_old_events_are_purged_after_24h():
    conn = store.connect(":memory:")
    now = utc_now()
    engine = Engine(conn, 10, 15)
    feed(engine, now)
    engine.evaluate_all(now + timedelta(hours=26))
    assert store.upcoming(conn) == [] and engine.events == {}


def test_demo_filters_hide_real_and_old_messages():
    from leave_now.schemas import CalendarEvent, make_message
    now = utc_now()
    real = make_message(CalendarEvent("manual-x", "Private", now + timedelta(hours=2), "UTC", "car",
                                      destination_label="Home"), source="manual", data_quality="scheduled")
    sim = build_scenario("normal", now, "Africa/Casablanca")          # produced at ~now

    after = Engine(store.connect(":memory:"), 10, 15, simulated_only=True, since=now + timedelta(seconds=1))
    assert all(after.handle(m, now) is None for m in [real, *sim])     # real + older -> ignored

    before = Engine(store.connect(":memory:"), 10, 15, simulated_only=True, since=now - timedelta(seconds=1))
    assert before.handle(real, now) is None                            # real -> always ignored
    assert all(before.handle(m, now) for m in sim)                     # fresh simulated -> kept
