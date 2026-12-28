with stop_visits as (
    select * from {{ ref('int_tides_stop_visits') }}
),

fct_tides_stop_visits as (
    select
        service_date,
        trip_id as trip_id_performed,
        -- TIDES numbers the stops a trip actually visited 1, 2, 3, ... with no gaps
        row_number() over (
            partition by feed_base64, service_date, trip_id
            order by stop_sequence
        ) as trip_stop_sequence,
        stop_sequence as scheduled_stop_sequence,
        vehicle_id,
        -- Whole seconds between the first and last time near the stop. NULL when no ping
        -- landed at the stop: the vehicle may have stopped there, but we did not see it.
        case
            when has_ping_at_stop
                then date_diff('second', actual_arrival_time, actual_departure_time)
        end as dwell,
        stop_id,
        schedule_arrival_time,
        schedule_departure_time,
        actual_arrival_time,
        actual_departure_time,
        'scheduled' as schedule_relationship
    from stop_visits
)

select * from fct_tides_stop_visits
