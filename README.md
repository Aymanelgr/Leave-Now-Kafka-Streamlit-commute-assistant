# Leave Now – commute assistant (Kafka + Streamlit)

[![tests](https://github.com/Aymanelgr/Leave-Now-Kafka-Streamlit-commute-assistant/actions/workflows/tests.yml/badge.svg)](https://github.com/Aymanelgr/Leave-Now-Kafka-Streamlit-commute-assistant/actions/workflows/tests.yml)

Tells you **when to leave** for your next event and warns you **before** you are late,
with an explanation and an honest label on how trustworthy the data is.

```
leave_by = event_start - travel_time - safety_buffer
```
 
| Status | When |  
|---|---|
| **on time** | now is before `leave_by` |
| **at risk** | now is at/after `leave_by` (you are using your buffer), or the data is stale / the trip is cancelled |
| **late** | leaving right now, you arrive after the event starts |
| **can't tell** | no destination, no travel time, or the event was cancelled – the app never guesses |

Built for Marrakech (`Africa/Casablanca`), mixed travel modes, fully local (no cloud).

---

## Architecture

```mermaid
flowchart LR
    subgraph Producers
        SIM["Simulator<br/>5 demo scenarios"]
        MAN["Manual events<br/>data/my_events.json"]
        POL["Route poller"]
    end

    ORS[("OpenRouteService<br/>api.heigit.org")]

    subgraph Kafka["Kafka (Docker, KRaft, 1 broker)"]
        T1[["calendar-events"]]
        T2[["route-estimates"]]
        T3[["commute-updates"]]
        T4[["commute-alerts"]]
    end

    subgraph Backend
        ENG["Decision engine<br/>rules.py"]
        DB[("SQLite<br/>latest decision per event")]
    end

    UI["Streamlit UI<br/>read-only"]

    SIM --> T1 & T2 & T3
    MAN --> T1 & T2
    T1 -->|group: route-poller| POL
    POL <-->|HTTPS| ORS
    POL --> T2
    T1 & T2 & T3 -->|group: engine| ENG
    ENG --> T4
    ENG --> DB
    DB --> UI
```

**Components**

| Component | File | Role |
|---|---|---|
| Simulator | `leave_now/simulator.py` | publishes labeled fake scenarios (normal, delay, missing location, stale, cancelled) |
| Manual events | `leave_now/manual_events.py` | publishes your own events + usual travel time from a private JSON file |
| Route poller | `leave_now/route_poller.py` + `connectors/ors.py` | 2nd consumer of `calendar-events`; asks OpenRouteService for travel times every 10 min |
| Decision engine | `leave_now/engine.py` + `rules.py` | the only decision maker: state per event → rules → SQLite + alerts |
| Storage | `leave_now/store.py` | SQLite (WAL); events + latest decision; purged 24 h after the event |
| UI | `ui/app.py` | Streamlit, refreshes every 10 s, **never touches Kafka** |
| Message formats | `leave_now/schemas.py` | versioned JSON envelope + 4 payload types, strict validation |

**Kafka topics**

| Topic | Written by | Read by | Payload |
|---|---|---|---|
| `calendar-events` | simulator, manual events | engine, route poller | start time + zone, mode, destination |
| `route-estimates` | simulator, manual events, route poller | engine | travel seconds + when it was measured |
| `commute-updates` | simulator | engine | delay / traffic / cancellation / cleared |
| `commute-alerts` | engine | (notifications, later) | status + leave-by + ETA + reasons |

The engine and the route poller use **different consumer groups**, so each receives every
calendar event independently – adding the poller required no change to the engine.

---

## Data pipeline

What happens to one event, from producer to screen:

```mermaid
sequenceDiagram
    autonumber
    participant P as Producer
    participant K as Kafka
    participant R as Route poller
    participant O as OpenRouteService
    participant E as Engine
    participant S as SQLite
    participant U as Streamlit UI

    P->>K: calendar-events (key = event id)
    K->>R: calendar event
    R->>O: route origin → destination (car/walk/bike)
    O-->>R: duration, distance
    R->>K: route-estimates (estimated)
    K->>E: event + estimate (+ any delay)
    Note over E: wait for the burst to end (debounce),<br/>then rules.decide()
    E->>S: save latest decision
    E->>K: commute-alerts (only if the status changed)
    loop every 30 s
        E->>E: re-decide (time passing changes the status)
    end
    loop every 10 s
        U->>S: read upcoming decisions
    end
```

1. **Produce** – every message is an envelope (`schema_version`, `message_id`, `produced_at`,
   `source`, `data_quality`) around a payload. Times always carry a time zone; durations are seconds.
   The **event id is the Kafka key**, so all messages about one event stay in order.
2. **Enrich** – the route poller reads new calendar events and adds a real travel time
   (`estimated`: road network, no live traffic). Bus has no transit routing in Marrakech, so it keeps
   your usual time (`scheduled`).
3. **Validate** – the engine decodes each message; malformed or unknown-version messages are logged
   and skipped, never crash the engine.
4. **Hold state** – latest event version, latest estimate (newest `observed_at` wins), and the delays
   since the last "cleared" update.
5. **Decide** – `rules.decide()` (pure function, all math in UTC):
   refuse to guess → check freshness → apply disruptions → compute `leave_by` / ETA → status,
   plus stale-data downgrade and 3-minute anti-flicker.
6. **Store** – latest decision per event in SQLite, plus the last status that was alerted.
7. **Alert** – publish to `commute-alerts` **only when the status changes** (duplicate guard that
   survives restarts).
8. **Show** – Streamlit reads SQLite every 10 s and shows status, leave-by, ETA, reasons, data label,
   estimate age, and a warning if the engine stops updating.

**Reliability**

| Concern | How it is handled |
|---|---|
| Engine restart | re-reads the topics from the beginning (the Kafka log is the source of truth) |
| Duplicate alerts | last alerted status stored in SQLite; replay sends nothing twice |
| Burst of messages | decisions are debounced (one decision after the burst) |
| Status flicker | needs 3+ min of margin to go back from "at risk" to "on time" |
| API failure / rate limit | estimate goes stale → shown as stale; poller backs off on HTTP 429 |
| Daylight saving / Ramadan offset changes | IANA zone names + UTC arithmetic, tested on a real clock-change night |

---

## Data labels (never fake "live")

| Label | Meaning | Source |
|---|---|---|
| `simulated` | demo data, not real | simulator |
| `scheduled` | your usual / timetable time, no live info | manual events (incl. bus) |
| `estimated` | routing engine, no live traffic | OpenRouteService (car, walk, bike) |
| `live` | real-time conditions | not used yet (would need e.g. Google Routes traffic) |

There is no public GTFS / GTFS-Realtime feed for Marrakech city buses (the operator changed in
December 2025), so bus times are never shown as live.

---

## CI pipeline

[`.github/workflows/tests.yml`](.github/workflows/tests.yml) runs on every push and pull request:
checkout → Python 3.12 → `pip install -r requirements.txt` → `python -m pytest -q`.
The tests need no Kafka, Docker or API key: the engine logic is tested without Kafka and the
OpenRouteService connector against a fake server.

---

## Folder layout

```
├── .github/workflows/tests.yml   CI: run the tests on every push
├── docker-compose.yml            Kafka 4.3.2 (KRaft) + optional web UI (--profile ui)
├── requirements.txt
├── .env.example                  copy to .env (never committed)
├── my_events.example.json        copy to data/my_events.json (never committed)
├── DEMO.md                       demo guide + 5-minute talk outline
├── leave_now/
│   ├── config.py                 settings from .env
│   ├── schemas.py                message formats + validation
│   ├── simulator.py              demo scenarios (producer)
│   ├── manual_events.py          your events (producer)
│   ├── route_poller.py           OpenRouteService travel times (consumer + producer)
│   ├── connectors/ors.py         one ORS API call, error handling
│   ├── rules.py                  pure decision rules
│   ├── engine.py                 Kafka consumer → rules → SQLite + alerts
│   ├── store.py                  SQLite read/write
│   ├── setup_topics.py           create the topics
│   ├── peek.py                   debug consumer: read everything back
│   └── demo.py                   one-command end-to-end demo with checks
├── ui/app.py                     Streamlit screen
├── tests/                        pytest suite
└── data/                         SQLite DB, logs, your events (ignored by git)
```

---

## How to run

Requirements: Docker Desktop (WSL2 on Windows), Python 3.12.

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
Copy-Item .env.example .env
docker compose up -d
python -m leave_now.setup_topics
```

**Demo (no personal data):** `python -m leave_now.demo` – see [DEMO.md](DEMO.md).

**Daily use** (one window each, venv active):

| Window | Command | Role |
|---|---|---|
| 1 | `python -m leave_now.engine` | decision engine |
| 2 | `streamlit run ui/app.py` | screen on http://localhost:8501 |
| 3 | `python -m leave_now.route_poller` | real travel times (optional; needs `ORS_API_KEY`, `ORIGIN_LAT/LON`) |

Edit `data/my_events.json`, then `python -m leave_now.manual_events`. Tests: `python -m pytest -q`.

> On Windows use `127.0.0.1:9092`, not `localhost` (Windows tries IPv6 first and stalls).

---

## Privacy

- Your origin is typed once in `.env`; nothing tracks your location.
- SQLite keeps only id, short title, start time, mode, destination **name** – no coordinates –
  and deletes it 24 h after the event.
- Keys live in `.env` (git-ignored) and are sent in a header, never in URLs or logs.
- The demo shows only simulated events from that run, so screenshots never contain personal data.

## Limitations / next steps

- No live traffic (Google Routes with traffic would need a billing account).
- No live bus data for Marrakech; bus uses your usual time.
- Next: Google Calendar (read-only OAuth), desktop notifications on "at risk".
