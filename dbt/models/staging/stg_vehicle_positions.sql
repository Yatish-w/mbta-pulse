-- Clean vehicle positions: typed, with an MBTA service date, minus stale or unusable rows.
with src as (
    select * from {{ source('raw', 'vehicle_positions') }}
)

select
    vehicle_id || '|' || to_char(updated_at at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS') as position_id,
    vehicle_id,
    trip_id,
    route_id,
    stop_id,
    direction_id::int                                   as direction_id,
    current_status,
    current_stop_sequence                               as stop_sequence,
    latitude,
    longitude,
    bearing,
    speed,
    occupancy_status,
    label,
    updated_at,
    fetched_at,
    extract(epoch from fetched_at - updated_at)         as staleness_s,
    -- the MBTA service day runs past midnight, so a 1:30 am train belongs to the previous day
    ((updated_at at time zone 'America/New_York') - interval '3 hours')::date as service_date
from src
where stop_id is not null
  and trip_id is not null
  and current_stop_sequence is not null
  and fetched_at - updated_at <= interval '5 minutes'   -- drop stale reports
