/*
    Staging model for the stops in each agency's GTFS schedule (stops.txt).
    Reads pre-downloaded parquet data from the local data/ directory.

    One row per stop, for each date and vehicle positions feed you downloaded.

    Before running: uv run python scripts/download_data.py --defaults
*/

SELECT
    -- Partition key (from Hive partitioning)
    date AS partition_date,

    -- The vehicle positions feed this schedule goes with (from Hive partitioning)
    base64url AS feed_base64,

    -- The schedule itself. A few feeds have more than one.
    schedule_base64url AS schedule_base64,

    stop_id,
    stop_code,
    stop_name,

    -- Where the stop is, as a GEOMETRY point (longitude, latitude)
    geometry

FROM read_parquet('data/schedules/date=*/base64url=*/schedule_base64url=*/stops.parquet', hive_partitioning=true, union_by_name=true)
