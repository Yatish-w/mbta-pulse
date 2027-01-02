-- Time between consecutive trains of the same line and direction leaving the
-- same station. Grouped by station rather than platform so that trains leaving
-- a terminal from two different tracks still form one stream.
with p as (
    select * from {{ ref('fct_stop_passages') }}
),

lagged as (
    select
        *,
        lag(departed_at) over w as prev_departed_at,
        lag(trip_id)     over w as prev_trip_id
    from p
    window w as (partition by route_id, direction_id, parent_station_id, service_date order by departed_at)
)

select
    passage_id,
    route_id,
    route_name,
    direction_id,
    direction_name,
    service_date,
    hour_et,
    parent_station_id,
    stop_id,
    station_name,
    trip_id,
    prev_trip_id,
    departed_at,
    extract(epoch from departed_at - prev_departed_at) as headway_s
from lagged
where prev_departed_at is not null
  -- under 30 s is the same train reported twice; over an hour is a service gap or overnight
  and departed_at - prev_departed_at between interval '30 seconds' and interval '60 minutes'
