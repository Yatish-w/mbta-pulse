# mbta-pulse

[![test](https://github.com/Yatish-w/mbta-pulse/actions/workflows/test.yml/badge.svg)](https://github.com/Yatish-w/mbta-pulse/actions/workflows/test.yml)

**A live data pipeline for Boston's subway.** It streams real-time train positions from the MBTA into Kafka, lands them in Postgres, and (coming next) models them with dbt into on-time and headway metrics for every line.

> Status: **week 1 of 5.** Ingestion works end to end. dbt models, orchestration and a dashboard are next ([roadmap](#roadmap)).

## Architecture

```mermaid
flowchart LR
    A[MBTA V3 API<br/>live vehicle positions] -->|poll every 10 s<br/>If-Modified-Since| B[producer<br/>Python]
    B -->|key = vehicle_id<br/>idempotent producer| C[(Redpanda<br/>Kafka API<br/>topic: vehicles)]
    C -->|batches of 500| D[consumer<br/>Python]
    D -->|ON CONFLICT DO NOTHING<br/>commit offsets after DB| E[(Postgres<br/>raw.vehicle_positions)]
    E -.-> F[dbt marts<br/>coming next]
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

## Roadmap

| Week | Milestone | |
|---|---|---|
| 1 | Producer → Redpanda → Postgres, Docker Compose, tests, CI | ✅ |
| 2 | dbt staging + marts: trips, dwell times, headways, on-time % by line; dbt tests in CI | |
| 3 | Dagster: schedules, sensors, data-quality checks, backfills | |
| 4 | Dashboard (an ASCII map of the T), demo GIF, measured numbers | |
| 5 | MCP server so an AI agent can ask "is the Red Line late right now?" | |

## Data

Live data from the [MBTA V3 API](https://api-v3.mbta.com/). This project is not affiliated with the MBTA.
