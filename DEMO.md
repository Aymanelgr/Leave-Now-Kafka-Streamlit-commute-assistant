# Leave Now – demo guide

## One-command demo

From `D:\proj leave me` with the venv active (Docker Desktop running):

```powershell
python -m leave_now.demo          # guided, press Enter between scenarios
python -m leave_now.demo --auto   # quick self-check, no pauses
```

It starts Kafka if needed, creates the topics, starts the engine and the UI on
**http://localhost:8502**, sends each scenario and checks the engine's answer.
It uses a separate database (`data/demo.db`) and shows **only simulated events from this run**,
so your personal events never appear on screen. Enter or Ctrl+C stops what it started.

Expected final line: `Result: 5/5 scenarios behaved as expected.`

## Scenarios

| # | Scenario | Situation | Expected | Why |
|---|---|---|---|---|
| 1 | `normal` | Class in 60 min by car, 20 min trip | **On time** | 60 − 20 − 10 buffer = 30 min to spare |
| 2 | `delay_at_risk` | Meeting in 40 min by bus, then +15 min delay | **At risk** | needs 45 min, has 40 → leave now |
| 3 | `missing_location` | No destination | **Can't tell** | refuses to guess, says what's missing |
| 4 | `stale_update` | Estimate is 40 min old | **At risk** | stale data can't confirm "on time" |
| 5 | `bus_cancelled` | Bus cancelled | **At risk** | no alternative route data → none invented |

Reproduce any one by hand (engine + UI running):
`python -m leave_now.simulator --scenario delay_at_risk`

## What the automated tests prove (`python -m pytest -q`)

| Area | Examples |
|---|---|
| Time & alert rules | exact leave-by, at-risk vs late boundary, buffer |
| Missing / bad data | no location, no estimate, stale estimate, malformed JSON, unknown time zone |
| Time zones | Africa/Casablanca, a daylight-saving night (times that never existed) |
| Duplicate alerts | one alert per status change, no re-alert after restart, anti-flicker |
| Time passing | "on time" becomes "at risk" with no new messages |
| Routing API | lon/lat order, key never in URL, 401/410/429/5xx/network handled |
| Privacy | demo hides real events, data purged 24 h after the event |

## 5-minute talk outline

1. **Problem (30 s)** – "When must I leave, and am I going to be late?" Simple formula:
   `leave_by = start − travel − buffer`. The hard part is *trustworthy, changing data*.
2. **Honest data (45 s)** – Marrakech has no public bus feed (operator changed Dec 2025),
   so every value carries a label: simulated / scheduled / estimated / live. Never fake "live".
3. **Architecture (1 min)** – show the README diagram. Producers (simulator, your events,
   route poller) → Kafka topics → decision engine → SQLite → Streamlit (read-only).
4. **Why Kafka (1 min)**
   - *Decoupling*: added real routing as a new consumer without touching the engine.
   - *Consumer groups*: engine and route poller both read `calendar-events` independently.
   - *Replay*: the engine rebuilds its state from the log after a restart; no lost data,
     and SQLite remembers sent alerts so there are no duplicates.
   - *Ordering*: messages keyed by event id stay in order.
5. **Live demo (1.5 min)** – `python -m leave_now.demo`, walk through scenarios 1, 2, 5.
6. **Quality (30 s)** – rules are pure functions → 50+ tests, including daylight-saving
   and restart cases. A test caught a real bug (a flickering "unknown" alert) → debouncing.
7. **Limits & next (15 s)** – no live traffic (Google Routes would need billing), no live bus
   data; next: Google Calendar read-only, notifications.
