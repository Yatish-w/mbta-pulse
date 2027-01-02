-- A train cannot leave a platform before it arrived.
select * from {{ ref('fct_stop_passages') }}
where dwell_s < 0
