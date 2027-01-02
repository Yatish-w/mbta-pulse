-- Service reliability per line, direction and hour.
--
-- Without schedules this measures headway REGULARITY, the way high-frequency
-- lines are usually judged: are trains evenly spaced?
--   bunched  = gap under half the hour's median (trains arriving in pairs)
--   long gap = gap over 1.5x the median (riders waiting much longer than usual)
with h as (
    select * from {{ ref('fct_headways') }}
),

stats as (
    select
        route_id, direction_id, service_date, hour_et,
        count(*)                                                    as headways,
        percentile_cont(0.5) within group (order by headway_s)      as median_headway_s,
        percentile_cont(0.9) within group (order by headway_s)      as p90_headway_s
    from h
    group by 1, 2, 3, 4
),

shares as (
    select
        h.route_id, h.direction_id, h.service_date, h.hour_et,
        avg((h.headway_s <  0.5 * s.median_headway_s)::int) as bunched_share,
        avg((h.headway_s >  1.5 * s.median_headway_s)::int) as long_gap_share
    from h
    join stats s using (route_id, direction_id, service_date, hour_et)
    group by 1, 2, 3, 4
),

fleet as (
    select route_id, direction_id, service_date, hour_et,
           count(distinct vehicle_id)          as trains_seen,
           percentile_cont(0.5) within group (order by dwell_s) as median_dwell_s
    from {{ ref('fct_stop_passages') }}
    group by 1, 2, 3, 4
)

select
    s.route_id,
    r.route_name,
    s.direction_id,
    case s.direction_id when 0 then r.direction_0 else r.direction_1 end as direction_name,
    s.service_date,
    s.hour_et,
    f.trains_seen,
    s.headways,
    round((s.median_headway_s / 60)::numeric, 1)          as median_headway_min,
    round((s.p90_headway_s / 60)::numeric, 1)             as p90_headway_min,
    round(f.median_dwell_s::numeric, 0)                   as median_dwell_s,
    round(sh.bunched_share::numeric, 3)                   as bunched_share,
    round(sh.long_gap_share::numeric, 3)                  as long_gap_share,
    round((1 - sh.bunched_share - sh.long_gap_share)::numeric, 3) as regular_share
from stats s
join shares sh using (route_id, direction_id, service_date, hour_et)
left join fleet f using (route_id, direction_id, service_date, hour_et)
left join {{ ref('routes') }} r on r.route_id = s.route_id
