/*
    Staging model for the stop times in each agency's GTFS schedule (stop_times.txt).
    Reads pre-downloaded parquet data from the local data/ directory.

    One row per scheduled stop on each trip, for each date and vehicle positions
    feed you downloaded. This lists every trip in the schedule, not only the trips
    that run on the date.

    Before running: uv run python scripts/download_data.py --defaults
*/

WITH stop_times AS (
    SELECT *
    FROM read_parquet('data/schedules/date=*/base64url=*/schedule_base64url=*/stop_times.parquet', hive_partitioning=true, union_by_name=true)
),

-- GTFS requires every agency in a schedule to use the same time zone, so take any one
timezones AS (
    SELECT
        date,
        base64url,
        schedule_base64url,
        any_value(agency_timezone) AS agency_timezone
    FROM read_parquet('data/schedules/date=*/base64url=*/schedule_base64url=*/agency.parquet', hive_partitioning=true, union_by_name=true)
    GROUP BY ALL
)

SELECT
    -- Partition key (from Hive partitioning)
    date AS partition_date,

    -- The vehicle positions feed this schedule goes with (from Hive partitioning)
    base64url AS feed_base64,

    -- The schedule itself. A few feeds have more than one.
    schedule_base64url AS schedule_base64,

    trip_id,
    stop_id,
    stop_sequence::integer AS stop_sequence,

    -- GTFS times count from the start of the service day and can pass 24:00:00
    -- (25:10:00 is 1:10 am the next day), so keep them as intervals, not clock times.
    -- They are blank at stops where the agency gives no exact time.
    TRY_CAST(NULLIF(trim(arrival_time), '') AS interval) AS arrival_time,
    TRY_CAST(NULLIF(trim(departure_time), '') AS interval) AS departure_time,

    agency_timezone

FROM stop_times
LEFT JOIN timezones USING (date, base64url, schedule_base64url)
