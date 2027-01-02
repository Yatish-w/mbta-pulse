{{ config(severity='warn') }}
-- Dwell over 30 minutes usually means a train was parked, not serving the stop.
select * from {{ ref('fct_stop_passages') }}
where dwell_s > 1800
