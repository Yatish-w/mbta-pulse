-- One row per train per stop it approached.
--
-- The MBTA reports each train every 15-60 s, so the STOPPED_AT status is often
-- missed between two reports. Instead, a train has *departed* a stop the first
-- time it is seen heading to a later stop in its trip. That works for every
-- train, and every train gets the same +/- one-report timing error.
with pos as (
    select * from {{ ref('stg_vehicle_positions') }}
),

-- At terminals the same stop_sequence can be reported first as the generic
-- platform and then as a specific track (70061 -> Alewife-01), so a visit is
-- keyed on the sequence and keeps the platform the train was last seen at.
visits as (
    select
        trip_id,
        vehicle_id,
        service_date,
        stop_sequence,
        (array_agg(route_id     order by updated_at desc))[1]            as route_id,
        (array_agg(direction_id order by updated_at desc))[1]            as direction_id,
        (array_agg(stop_id      order by updated_at desc))[1]            as stop_id,
        min(updated_at)                                              as first_seen_at,
        min(updated_at) filter (where current_status = 'STOPPED_AT') as arrived_at,
        max(updated_at)                                              as last_seen_at
    from pos
    group by 1, 2, 3, 4
),

ordered as (
    select
        *,
        lead(first_seen_at) over w as next_first_seen_at,
        lead(stop_sequence) over w as next_stop_sequence
    from visits
    window w as (partition by trip_id, vehicle_id, service_date order by stop_sequence)
)

select
    md5(trip_id || '|' || vehicle_id || '|' || service_date || '|' || stop_sequence) as visit_id,
    trip_id,
    vehicle_id,
    route_id,
    direction_id,
    service_date,
    stop_id,
    stop_sequence,
    first_seen_at,
    arrived_at,
    last_seen_at,
    case
        when next_stop_sequence > stop_sequence
         and next_first_seen_at >= first_seen_at
         and next_first_seen_at - last_seen_at <= interval '10 minutes'  -- otherwise a data gap
        then next_first_seen_at
    end as departed_at
from ordered
