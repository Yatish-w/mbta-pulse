-- Raw landing table: one row per (vehicle, position timestamp).
-- The primary key makes writes idempotent: replaying Kafka never duplicates rows.
CREATE SCHEMA IF NOT EXISTS raw;

CREATE TABLE IF NOT EXISTS raw.vehicle_positions (
    vehicle_id            text        NOT NULL,
    updated_at            timestamptz NOT NULL,
    route_id              text,
    trip_id               text,
    stop_id               text,
    direction_id          smallint,
    current_status        text,
    current_stop_sequence integer,
    latitude              double precision,
    longitude             double precision,
    bearing               double precision,
    speed                 double precision,
    occupancy_status      text,
    label                 text,
    fetched_at            timestamptz,
    ingested_at           timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (vehicle_id, updated_at)
);

CREATE INDEX IF NOT EXISTS vehicle_positions_route_time
    ON raw.vehicle_positions (route_id, updated_at);
