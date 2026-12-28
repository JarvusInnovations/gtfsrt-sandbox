/*
    Staging model for GTFS-RT service alerts.
    Reads pre-downloaded parquet data from the local data/ directory.

    Denormalized: one row per informed_entity within each alert.

    union_by_name=true matches columns by name across files. The archive adds
    columns over time, so files from different dates can have different columns.
    A column that an older file lacks reads as NULL.

    Before running: uv run python scripts/download_data.py --defaults
*/

SELECT
    -- Partition key (from Hive partitioning)
    date AS partition_date,

    -- Feed identifier (from Hive partitioning)
    base64url AS feed_base64,

    -- Source metadata
    feed_url,
    to_timestamp(feed_timestamp) AS feed_timestamp,
    entity_id,

    -- Alert fields
    cause,
    effect,
    severity_level,

    -- Active period (only the first one, if the alert has several)
    to_timestamp(active_period_start) AS active_period_start,
    to_timestamp(active_period_end) AS active_period_end,

    -- Text content (the first translation published, which may not be English)
    header_text,
    description_text,
    url,

    -- Informed entity
    agency_id,
    route_id,
    route_type,
    stop_id,
    trip_id,
    trip_route_id,
    trip_direction_id,

    -- generated ID
    uuid() as _uuid

FROM read_parquet('data/service_alerts/date=*/base64url=*/data.parquet', hive_partitioning=true, union_by_name=true)
