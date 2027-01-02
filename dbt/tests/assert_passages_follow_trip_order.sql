-- Within one trip, a later stop must not be departed before an earlier one.
with ordered as (
    select trip_id, vehicle_id, service_date, stop_sequence, departed_at,
           lag(departed_at) over (partition by trip_id, vehicle_id, service_date
                                  order by stop_sequence) as prev_departed_at
    from {{ ref('fct_stop_passages') }}
)
select * from ordered
where departed_at < prev_departed_at
