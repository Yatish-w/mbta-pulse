-- Every time a train left a stop, with names and dwell time.
with v as (
    select * from {{ ref('int_stop_visits') }}
    where departed_at is not null
)

select
    v.visit_id                                              as passage_id,
    v.trip_id,
    v.vehicle_id,
    v.route_id,
    r.route_name,
    v.direction_id,
    case v.direction_id when 0 then r.direction_0 else r.direction_1 end as direction_name,
    v.service_date,
    v.stop_id,
    s.parent_station_id,
    s.station_name,
    s.platform_name,
    v.stop_sequence,
    v.arrived_at,
    v.departed_at,
    -- upper bound: departure is detected at the first report after leaving
    case when v.arrived_at is not null and v.departed_at >= v.arrived_at
         then extract(epoch from v.departed_at - v.arrived_at) end as dwell_s,
    extract(hour from v.departed_at at time zone 'America/New_York')::int as hour_et
from v
left join {{ ref('stops') }}  s on s.stop_id = v.stop_id
left join {{ ref('routes') }} r on r.route_id = v.route_id
