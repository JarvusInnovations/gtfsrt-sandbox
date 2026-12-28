{{
    config(
        materialized='table'
    )
}}

/*
    Works out when each vehicle served each stop, from positions alone.

    A vehicle reports a position (a "ping") only every so often, and most stops fall
    between two pings. So this model joins stops to the path between pings, not to the
    pings themselves:

        ping ●───────────────────● ping
                     ▲
                    stop

    See docs/lessons/stop_visits.md for a guided tour with real numbers.
*/

-- 1. Clean up the pings: one row per vehicle and time, only while on a trip
with pings as (
    select distinct on (feed_base64, vehicle_id, pinged_at)
        partition_date,
        feed_base64,
        vehicle_id,
        trip_id,
        strptime(start_date, '%Y%m%d')::date as service_date,
        coalesce(vehicle_timestamp, feed_timestamp) as pinged_at,
        geometry
    from {{ ref('stg_vehicle_positions') }}
    where trip_id != ''
        and start_date != ''
        and vehicle_id is not null
        and geometry is not null
    order by feed_base64, vehicle_id, pinged_at, feed_timestamp
),

-- 2. Pair each ping with the next one on the same trip
ping_pairs as (
    select
        *,
        lead(geometry) over next_ping as next_geometry,
        lead(pinged_at) over next_ping as next_pinged_at
    from pings
    window next_ping as (
        partition by feed_base64, service_date, trip_id, vehicle_id
        order by pinged_at
    )
),

-- 3. Draw a straight line between the two: one "leg" of the trip.
--    Skip long gaps, where the vehicle's real path is anyone's guess.
legs as (
    select
        *,
        epoch(next_pinged_at) - epoch(pinged_at) as leg_seconds,
        ST_MakeLine(geometry, next_geometry) as path
    from ping_pairs
    where next_pinged_at - pinged_at <= interval '{{ var("max_leg_seconds") }} seconds'
),

-- 4. THE SPATIAL JOIN: find every stop near each leg.
--    These coordinates are degrees, so this first pass uses a rough distance in degrees
--    that is a bit too generous anywhere between 63 degrees south and 63 degrees north.
--    Step 6 measures properly, in meters.
--
--    "Near" is the only join condition here on purpose. DuckDB has a fast spatial join,
--    but uses it only when the spatial test stands alone. Step 5 matches everything else.
stop_locations as (
    select distinct
        schedule_base64,
        stop_id,
        geometry as stop_geometry
    from {{ ref('stg_schedule_stops') }}
    where geometry is not null
),

nearby_stops as materialized (
    select *
    from legs
    inner join stop_locations
        on ST_DWithin(path, stop_geometry, {{ var("stop_radius_meters") }} / 50000.0)
),

-- 5. Keep only the stops this trip is scheduled to serve. This drops the stop
--    across the street, and stops that only other routes use.
trip_stops as (
    select
        nearby_stops.*,
        stop_times.stop_sequence,
        -- GTFS counts from "noon minus 12 hours", which is midnight except on the
        -- two days a year when the clocks change
        timezone(stop_times.agency_timezone, service_date + interval 12 hour)
            - interval 12 hour + stop_times.arrival_time as schedule_arrival_time,
        timezone(stop_times.agency_timezone, service_date + interval 12 hour)
            - interval 12 hour + stop_times.departure_time as schedule_departure_time,
        -- How far along the leg the vehicle was when it passed closest to the stop:
        -- 0 is the first ping, 1 is the next ping. A parked vehicle has a leg of no length.
        case
            when ST_Length(path) = 0 then 0
            else ST_LineLocatePoint(path, stop_geometry)
        end as fraction_along
    from nearby_stops
    inner join {{ ref('stg_schedule_stop_times') }} as stop_times
        using (partition_date, feed_base64, schedule_base64, trip_id, stop_id)
),

-- 6. Turn that fraction into a time and a distance in meters, and apply the real radius
passes as (
    select
        *,
        pinged_at + to_seconds(fraction_along * leg_seconds) as passed_at,
        ST_Distance_Sphere(
            ST_LineInterpolatePoint(path, fraction_along), stop_geometry
        ) as distance_meters,
        least(
            ST_Distance_Sphere(geometry, stop_geometry),
            ST_Distance_Sphere(next_geometry, stop_geometry)
        ) as nearest_ping_meters
    from trip_stops
    where distance_meters <= {{ var("stop_radius_meters") }}
),

-- 7. A vehicle waiting at a stop makes several passes in a row. Group them into one
--    visit, and start a new visit if the vehicle comes back much later.
visit_starts as (
    select
        *,
        coalesce(
            passed_at - lag(passed_at) over passes_in_order > interval 5 minute, true
        ) as is_new_visit
    from passes
    window passes_in_order as (
        partition by feed_base64, service_date, trip_id, stop_sequence, vehicle_id
        order by passed_at
    )
),

numbered_visits as (
    select
        *,
        count(*) filter (where is_new_visit) over (
            partition by feed_base64, service_date, trip_id, stop_sequence, vehicle_id
            order by passed_at
            rows unbounded preceding
        ) as visit_number
    from visit_starts
),

visits as (
    select
        feed_base64,
        service_date,
        trip_id,
        vehicle_id,
        stop_id,
        stop_sequence,
        visit_number,
        min(schedule_arrival_time) as schedule_arrival_time,
        min(schedule_departure_time) as schedule_departure_time,
        min(passed_at) as actual_arrival_time,
        max(passed_at) as actual_departure_time,
        min(distance_meters) as distance_meters,
        min(nearest_ping_meters) <= {{ var("stop_radius_meters") }} as has_ping_at_stop
    from numbered_visits
    group by all
)

-- 8. A trip serves each scheduled stop once, so keep the visit that came closest
select *
from visits
qualify row_number() over (
    partition by feed_base64, service_date, trip_id, stop_sequence
    order by distance_meters, actual_arrival_time
) = 1
