# mbta-pulse

[![test](https://github.com/Yatish-w/mbta-pulse/actions/workflows/test.yml/badge.svg)](https://github.com/Yatish-w/mbta-pulse/actions/workflows/test.yml)

**A live data pipeline for Boston's subway.** It streams real-time train positions from the MBTA into Kafka, lands them in Postgres, and models them with dbt into stop departures, dwell times and headway regularity for every line.

> Status: **week 2 of 5.** Ingestion and dbt models work end to end. Orchestration and a dashboard are next ([roadmap](#roadmap)).

## Architecture

```mermaid
flowchart LR
    A[MBTA V3 API<br/>live vehicle positions] -->|poll every 10 s<br/>If-Modified-Since| B[producer<br/>Python]
    B -->|key = vehicle_id<br/>idempotent producer| C[(Redpanda<br/>Kafka API<br/>topic: vehicles)]
    C -->|batches of 500| D[consumer<br/>Python]
    D -->|ON CONFLICT DO NOTHING<br/>commit offsets after DB| E[(Postgres<br/>raw.vehicle_positions)]
    E --> F[dbt<br/>staging → intermediate → marts]
    F -.-> G[dashboard + MCP<br/>coming next]
```

- **Producer:** polls `/vehicles` for light and heavy rail every 10 seconds.
  - It sends `If-Modified-Since`, so unchanged responses cost almost nothing against the rate limit.
  - It publishes only vehicles whose position actually changed, as JSON keyed by `vehicle_id`. Every update for a train lands on the same partition, in order.
- **Consumer:** reads in batches and writes each batch in one transaction. It commits Kafka offsets **only after** Postgres commits.
- **Raw table:** keyed on `(vehicle_id, updated_at)` with `ON CONFLICT DO NOTHING`, so replaying Kafka never creates duplicates.

## Delivery guarantees, tested

Kafka gives at-least-once delivery. Idempotent writes turn that into exactly one row per event. I verified it by killing the consumer with `SIGKILL` while the producer kept publishing:

| Moment | Messages in Kafka | Rows in Postgres |
|---|---|---|
| Before the crash | 282 | 282 |
| 40 s after the kill (consumer down) | 384 | 282 |
| After restart and catch-up | **442** | **442** |

The consumer resumed from its last committed offset and wrote the 102-message backlog in one batch. Duplicate `(vehicle_id, updated_at)` pairs: **0**.

## From positions to reliability (dbt)

The API only says where each train is right now. The dbt project in [`dbt/`](dbt) turns that stream into events and metrics:

```mermaid
flowchart LR
    R[(raw.vehicle_positions)] --> S[stg_vehicle_positions<br/>types, service date,<br/>drop stale reports]
    S --> I[int_stop_visits<br/>one row per train per stop]
    I --> P[fct_stop_passages<br/>departures + dwell]
    P --> H[fct_headways<br/>gap to the previous train]
    H --> A[agg_route_hourly<br/>regularity by line and hour]
    SEED[seeds: stops, routes] --> P
```

- **Detecting a departure.** Trains report every 15 to 60 seconds, so the brief `STOPPED_AT` status is often missed. Instead, a train has left a stop the first time it is seen heading to a later stop in its trip. Every train then carries the same timing error, about one report, which matters more for comparing trains than absolute precision does.
- **Terminal tracks.** At terminals such as Alewife, a train is first reported at the generic platform and then reassigned to a specific track with the same stop sequence. The uniqueness test on `int_stop_visits` caught this. A visit is now keyed on the sequence and keeps the platform the train actually left from, and headways are grouped by station so both tracks count as one stream of trains.
- **Service day.** Trains after midnight belong to the previous day's service, as in the MBTA's own schedules.
- **Regularity, not schedule adherence.** Subway lines run by frequency, so the marts measure spacing rather than lateness. *Bunched* means a gap under half the hour's median (trains arriving in pairs). *Long gap* means over 1.5 times the median (riders waiting much longer than usual).

What the models show for one evening (Sunday 27 December 2026, 5 to 11 pm, holiday week):

| Line | Typical headway | Regular | Bunched | Long gaps | Median dwell |
|---|---|---|---|---|---|
| Orange | 7.6 min | 98% | 0% | 2% | 48 s |
| Blue | 7.6 min | 93% | 2% | 5% | 45 s |
| Green B | 10.9 min | 86% | 3% | 11% | 46 s |
| Green E | 13.8 min | 83% | 8% | 8% | 47 s |
| Green C | 10.7 min | 82% | 9% | 9% | 43 s |
| Green D | 11.7 min | 76% | 11% | 13% | 47 s |
| Red | 7.0 min | 61% | 14% | 24% | 53 s |

The Red Line's low score is partly structural: between Alewife and JFK, Ashmont and Braintree trains share the track, and the two branches don't always interleave evenly, so riders on the shared section see short and long gaps alternate. One evening is a small sample. The numbers will mean more once weeks of data are in.

Run it against the local stack:

```bash
cd dbt
../.venv/Scripts/dbt build --profiles-dir .      # seeds, models and 21 data tests
```

## Run it

Needs Docker. No API key is required: the free tier allows 20 requests a minute, and the producer uses 6.

```bash
git clone https://github.com/Yatish-w/mbta-pulse && cd mbta-pulse
cp .env.example .env          # optional: add a free MBTA key
docker compose up -d --build
```

- **Kafka console:** http://localhost:8080 (topic `vehicles`, 3 partitions)
- **Postgres:** `docker compose exec postgres psql -U pulse -d pulse` (the dev-only password is in `docker-compose.yml`)

```sql
SELECT route_id, count(DISTINCT vehicle_id) AS trains
FROM raw.vehicle_positions
WHERE updated_at > now() - interval '5 minutes'
GROUP BY 1 ORDER BY 2 DESC;
```

## Tests

```bash
python -m venv .venv && .venv/Scripts/pip install -r requirements-dev.txt   # or .venv/bin on macOS/Linux
python -m pytest
```

- **Parser:** tested against a real saved API response.
- **Client:** conditional requests, `304` handling, rate-limit backoff.
- **Malformed messages:** skipped, never crash the consumer. A test caught a real bug here: valid JSON like `null` used to crash it.
- **Integration:** replaying a batch against real Postgres writes zero duplicates. It runs in CI with a Postgres service container.
- **dbt:** 21 tests: uniqueness and not-null on every key, accepted values, foreign keys to the stop and route seeds, and checks that dwell is never negative, departures follow trip order, and shares stay between 0 and 1. CI loads a two-hour sample of real data (17,471 rows) and runs `dbt build` on it.

## Roadmap

| Week | Milestone | |
|---|---|---|
| 1 | Producer → Redpanda → Postgres, Docker Compose, tests, CI | ✅ |
| 2 | dbt staging + marts: stop departures, dwell times, headway regularity by line; dbt tests in CI | ✅ |
| 3 | Dagster: schedules, sensors, data-quality checks, backfills | |
| 4 | Dashboard (an ASCII map of the T), demo GIF, measured numbers | |
| 5 | MCP server so an AI agent can ask "is the Red Line late right now?" | |
| Later | Compare against published schedules (GTFS) for on-time performance | |

## Data

Live data from the [MBTA V3 API](https://api-v3.mbta.com/). This project is not affiliated with the MBTA.
