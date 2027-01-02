select * from {{ ref('agg_route_hourly') }}
where bunched_share not between 0 and 1
   or long_gap_share not between 0 and 1
   or regular_share not between 0 and 1
