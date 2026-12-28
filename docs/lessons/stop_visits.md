# Lesson: When Did Each Bus Serve Each Stop?

A vehicle positions feed tells you where every bus was. It doesn't tell you when each bus reached each stop, and that is the question riders and planners ask.

In this lesson you answer it with a **spatial join**: matching two tables by where things are instead of by a shared ID. You will:

1. Look at the location data inside a GeoParquet file
2. Load the stops for one trip
3. Match bus positions to stops, and see why the obvious way misses most of them
4. Match the *path between* positions instead
5. Build the full table for a day
6. Compare it with the schedule
7. Find out what makes the query fast, and what doesn't

The result is the sandbox's `fct_tides_stop_visits` table, which follows the [TIDES stop_visits](https://tides-transit.org/main/tables/) format.

**The data:** AC Transit (Oakland, California), the archive's file for January 24, 2026. Archive days run on UTC, so the file covers 4 pm Friday to 4 pm Saturday in Oakland. Every number below came from running these queries on that file with DuckDB 1.5.6. Your times will differ, but your counts should match.

## Before You Start

Follow the [Quick Start](../../README.md#quick-start) to install the tools. You need the DuckDB command line tool, **version 1.5 or later** (check with `duckdb --version`). Then download the sample data and build the tables:

```bash
uv run python scripts/download_data.py --defaults
uv run dbt run
```

The download is about 120 MB. This lesson uses 23 MB of it: the vehicle positions (18 MB) and the schedule (5 MB).

> **Set up the sandbox before this lesson existed?** Run `uv sync` first, then both commands above. The download skips files you already have and adds the schedule.

Open the database with `duckdb sandbox.duckdb` (add `-ui` if you prefer notebooks) and run this first:

```sql
INSTALL spatial;
LOAD spatial;
SET geometry_always_xy = true;
SET TimeZone = 'America/Los_Angeles';
```

`spatial` adds the functions that start with `ST_`. The third line says our points are written longitude first, then latitude, which is how GeoParquet stores them. Get that backwards and distances come out wrong without any error, so DuckDB 2.0 makes you choose.

Keep this session open. Later steps use tables that earlier steps create.

## Step 1: Look at the Location Data

```sql
SELECT column_name, column_type
FROM (DESCRIBE FROM 'data/vehicle_positions/date=2026-01-24/*/data.parquet')
WHERE column_name IN ('vehicle_id', 'latitude', 'longitude', 'geometry');
```

```
┌─────────────┬───────────────────────┐
│ column_name │      column_type      │
│   varchar   │        varchar        │
├─────────────┼───────────────────────┤
│ vehicle_id  │ VARCHAR               │
│ latitude    │ FLOAT                 │
│ longitude   │ FLOAT                 │
│ geometry    │ GEOMETRY('OGC:CRS84') │
└─────────────┴───────────────────────┘
```

`latitude` and `longitude` are just numbers. `geometry` holds the same position as a *point*, a single value that DuckDB knows is a place on Earth. How does it know? The file says so:

```sql
SELECT decode(value) AS geo
FROM parquet_kv_metadata('data/vehicle_positions/date=2026-01-24/*/data.parquet')
WHERE decode(key) = 'geo';
```

The result, spread over several lines:

```json
{
  "version": "1.1.0",
  "primary_column": "geometry",
  "columns": {
    "geometry": {
      "encoding": "WKB",
      "geometry_types": ["Point"],
      "bbox": [-122.42324829101562, 37.409324645996094, -121.88658142089844, 37.99712371826172]
    }
  }
}
```

That note is what makes a Parquet file a [GeoParquet](https://geoparquet.org/) file. It names the location column, says how it is written, and gives the box that contains every point. Any tool that knows GeoParquet can use the file as it is. For example, a recent [QGIS](https://qgis.org/) can open it as a map layer, if its build includes Parquet support.

## Step 2: Load the Stops for One Trip

The schedule's `stops` file is GeoParquet too. Take one trip, a Saturday morning run on Route 52, and get its stops in order:

```sql
CREATE TEMP TABLE trip_stops AS
SELECT stop_sequence, stop_id, stop_name, geometry
FROM stg_schedule_stop_times
JOIN stg_schedule_stops USING (partition_date, feed_base64, schedule_base64, stop_id)
WHERE trip_id = '2300070'
    AND partition_date = '2026-01-24';

FROM trip_stops ORDER BY stop_sequence LIMIT 5;
```

```
┌───────────────┬─────────┬────────────────────────────┬───────────────────────────────┐
│ stop_sequence │ stop_id │         stop_name          │           geometry            │
│     int32     │ varchar │          varchar           │     geometry('ogc:crs84')     │
├───────────────┼─────────┼────────────────────────────┼───────────────────────────────┤
│             1 │ 5656    │ Monroe St & 10th St        │ POINT (-122.298515 37.884267) │
│             2 │ 235     │ San Pablo Av & Monroe St   │ POINT (-122.297213 37.88441)  │
│             3 │ 635     │ San Pablo Av & Harrison St │ POINT (-122.296452 37.882043) │
│             4 │ 630     │ San Pablo Av & Gilman St   │ POINT (-122.295773 37.879897) │
│             5 │ 640     │ San Pablo Av & Page St     │ POINT (-122.294932 37.877324) │
└───────────────┴─────────┴────────────────────────────┴───────────────────────────────┘
```

## Step 3: Match Positions to Stops

Now get the positions ("pings") the bus sent on that trip:

```sql
CREATE TEMP TABLE trip_pings AS
SELECT DISTINCT vehicle_timestamp, geometry
FROM stg_vehicle_positions
WHERE trip_id = '2300070'
    AND start_date = '20260124';

SELECT
    count(*) AS pings,
    min(vehicle_timestamp) AS first_ping,
    max(vehicle_timestamp) AS last_ping
FROM trip_pings;
```

```
┌───────┬──────────────────────────┬──────────────────────────┐
│ pings │        first_ping        │        last_ping         │
│ int64 │ timestamp with time zone │ timestamp with time zone │
├───────┼──────────────────────────┼──────────────────────────┤
│    30 │ 2026-01-24 09:56:03-08   │ 2026-01-24 10:25:05-08   │
└───────┴──────────────────────────┴──────────────────────────┘
```

The obvious plan is to say the bus was at a stop when a ping lands within 30 meters of it. That is a spatial join: the `ON` line compares places, not IDs.

```sql
SELECT
    count(DISTINCT stop_sequence) AS stops_found,
    (SELECT count(*) FROM trip_stops) AS stops_scheduled
FROM trip_pings
JOIN trip_stops
    ON ST_Distance_Sphere(trip_pings.geometry, trip_stops.geometry) <= 30;
```

```
┌─────────────┬─────────────────┐
│ stops_found │ stops_scheduled │
│    int64    │      int64      │
├─────────────┼─────────────────┤
│           7 │              24 │
└─────────────┴─────────────────┘
```

Only 7 of 24. The bus didn't skip the rest. It sent 30 pings in 29 minutes, about one a minute, and a bus covers a lot of ground in a minute. Most stops fall *between* two pings.

You could use a bigger circle, but then the bus "arrives" while it is still a block away.

## Step 4: Match the Path Instead

We know where the bus was at 10:03 and at 10:04, so we can draw a line between the two and ask which stops that line passes.

```
ping ●───────────────────● ping
             ▲
            stop
```

```sql
CREATE TEMP TABLE trip_legs AS
SELECT
    ST_MakeLine(geometry, lead(geometry) OVER (ORDER BY vehicle_timestamp)) AS path
FROM trip_pings
QUALIFY path IS NOT NULL;

SELECT
    count(DISTINCT stop_sequence) AS stops_found,
    (SELECT count(*) FROM trip_stops) AS stops_scheduled
FROM trip_legs
JOIN trip_stops
    ON ST_Distance_Sphere(
        -- the point on the path that is closest to the stop
        ST_LineInterpolatePoint(path, ST_LineLocatePoint(path, geometry)),
        geometry
    ) <= 30;
```

```
┌─────────────┬─────────────────┐
│ stops_found │ stops_scheduled │
│    int64    │      int64      │
├─────────────┼─────────────────┤
│          20 │              24 │
└─────────────┴─────────────────┘
```

20 of 24, with the same 30 meters. The closest point also gives us a time. If the bus passed the stop 40% of the way along a leg, we say it was there 40% of the way between the two ping times.

## Step 5: Do It for Every Trip

You already did, when you ran `dbt run`. The model [`int_tides_stop_visits`](../../models/intermediate/int_tides_stop_visits.sql) does steps 2 to 4 for the whole file. Open it and read along. It adds three things:

- **It only keeps stops on the trip's own schedule.** Within 30 meters of a bus there is often a stop across the street, or one for another route.
- **It groups passes into visits.** A bus waiting at a stop is near it for several legs in a row. The first time is the arrival and the last is the departure. If the bus comes back more than 5 minutes later, that is a new visit, and we keep the one that came closest.
- **It ignores gaps longer than 3 minutes** between pings, because a straight line is a poor guess at the path over that long.

Now compare the two methods across every trip in the file:

```sql
WITH trips_seen AS (
    SELECT DISTINCT service_date, trip_id FROM int_tides_stop_visits
)
SELECT
    count(*) AS scheduled_stops,
    count(visits.stop_id) AS found,
    round(100.0 * count(*) FILTER (visits.has_ping_at_stop) / count(*), 1) AS pct_with_a_ping,
    round(100.0 * count(visits.stop_id) / count(*), 1) AS pct_with_the_path
FROM trips_seen
JOIN stg_schedule_stop_times USING (trip_id)
LEFT JOIN int_tides_stop_visits AS visits USING (service_date, trip_id, stop_sequence);
```

```
┌─────────────────┬────────┬─────────────────┬───────────────────┐
│ scheduled_stops │ found  │ pct_with_a_ping │ pct_with_the_path │
│      int64      │ int64  │     double      │      double       │
├─────────────────┼────────┼─────────────────┼───────────────────┤
│          215585 │ 168762 │            29.5 │              78.3 │
└─────────────────┴────────┴─────────────────┴───────────────────┘
```

Using the path takes us from about 3 stops in 10 to almost 8 in 10. Some of what is still missing was never in the file: trips already under way when it starts, or still running when it ends, count as missing stops here. For trips that fit entirely inside the file, the path finds 83%.

## Step 6: Compare with the Schedule

Here is the Route 52 trip, stop by stop:

```sql
SELECT
    trip_stops.stop_sequence AS seq,
    stop_name,
    strftime(schedule_arrival_time, '%-I:%M:%S') AS scheduled,
    strftime(actual_arrival_time, '%-I:%M:%S') AS arrived,
    strftime(actual_departure_time, '%-I:%M:%S') AS departed,
    distance_meters::int AS meters,
    has_ping_at_stop AS ping
FROM trip_stops
LEFT JOIN int_tides_stop_visits AS visits
    ON visits.stop_sequence = trip_stops.stop_sequence
    AND visits.trip_id = '2300070'
    AND visits.service_date = '2026-01-24'
ORDER BY seq;
```

```
┌───────┬───────────────────────────────────────────────────┬───────────┬──────────┬──────────┬────────┬─────────┐
│  seq  │                     stop_name                     │ scheduled │ arrived  │ departed │ meters │  ping   │
│ int32 │                      varchar                      │  varchar  │ varchar  │ varchar  │ int32  │ boolean │
├───────┼───────────────────────────────────────────────────┼───────────┼──────────┼──────────┼────────┼─────────┤
│     1 │ Monroe St & 10th St                               │ 10:00:00  │ 9:56:03  │ 10:00:52 │      0 │ true    │
│     2 │ San Pablo Av & Monroe St                          │ 10:00:23  │ 10:02:42 │ 10:02:47 │      6 │ true    │
│     3 │ San Pablo Av & Harrison St                        │ 10:01:14  │ 10:03:41 │ 10:03:44 │      1 │ true    │
│     4 │ San Pablo Av & Gilman St                          │ 10:02:01  │ 10:04:06 │ 10:04:06 │      4 │ false   │
│     5 │ San Pablo Av & Page St                            │ 10:02:55  │ 10:04:33 │ 10:04:33 │      5 │ false   │
│     6 │ Cedar St & San Pablo Av                           │ 10:03:49  │ 10:06:00 │ 10:06:00 │      0 │ true    │
│     7 │ Cedar St & Cornell Av                             │ 10:04:30  │ 10:06:31 │ 10:06:31 │      2 │ false   │
│     8 │ Cedar St & Chestnut St                            │ 10:05:27  │ 10:07:18 │ 10:07:18 │      1 │ false   │
│     9 │ Cedar St & Acton St                               │ 10:06:32  │ 10:08:06 │ 10:08:08 │      1 │ true    │
│    10 │ Sacramento St & Cedar St                          │ NULL      │ NULL     │ NULL     │   NULL │ NULL    │
│    11 │ Sacramento St & Virginia St (North Berkeley BART) │ 10:07:56  │ 10:09:15 │ 10:09:15 │      8 │ false   │
│    12 │ University Av & Sacramento St                     │ 10:10:06  │ 10:12:15 │ 10:12:15 │     25 │ false   │
│    13 │ University Av & California St                     │ 10:10:50  │ 10:13:03 │ 10:13:03 │      6 │ false   │
│    14 │ University Av & Grant St                          │ 10:12:22  │ 10:14:04 │ 10:14:04 │      5 │ false   │
│    15 │ University Av & Martin Luther King Jr Way         │ 10:13:15  │ 10:14:50 │ 10:14:50 │      0 │ true    │
│    16 │ University Av & Kala Bagai Way                    │ 10:15:00  │ 10:16:03 │ 10:16:03 │     19 │ false   │
│    17 │ Oxford St & Berkeley Way                          │ NULL      │ NULL     │ NULL     │   NULL │ NULL    │
│    18 │ Hearst Av & Euclid Av                             │ 10:19:06  │ 10:18:45 │ 10:18:46 │      0 │ true    │
│    19 │ Hearst Av & Le Roy Av                             │ 10:20:00  │ 10:20:05 │ 10:20:05 │     25 │ false   │
│    20 │ Gayley Rd & Stadium Rimway                        │ 10:22:48  │ 10:21:38 │ 10:21:38 │      5 │ false   │
│    21 │ Piedmont Av & UC Faculty Club                     │ 10:23:56  │ 10:22:24 │ 10:22:24 │     16 │ false   │
│    22 │ Piedmont Av & Bancroft Way                        │ NULL      │ NULL     │ NULL     │   NULL │ NULL    │
│    23 │ Bancroft Way & College Av                         │ 10:25:26  │ 10:23:38 │ 10:23:38 │     13 │ false   │
│    24 │ Bancroft Way & Telegraph Av                       │ NULL      │ NULL     │ NULL     │   NULL │ NULL    │
└───────┴───────────────────────────────────────────────────┴───────────┴──────────┴──────────┴────────┴─────────┘
  24 rows                                                                                              7 columns
```

Things to notice:

- **Stop 1:** the bus sat there from 9:56 and left at 10:00:52, 52 seconds late. At a first stop, compare *departure* with the schedule. The arrival is just the driver getting there early.
- **Stops 10, 17 and 22 are missing.** The bus turns a corner near each of them. Our straight line cuts the corner and passes more than 30 meters from the stop.
- **Stop 24 is missing** because the last ping on this trip came before the bus got there.
- **Rows where `ping` is false** are estimates from the path. We know the bus went by, but not whether it stopped.

Now the whole day. How late did buses run on Saturday, by hour?

```sql
SELECT
    hour(schedule_departure_time) AS hour_of_day,
    count(*) AS visits,
    round(median(epoch(actual_departure_time - schedule_departure_time)) / 60, 1) AS minutes_late,
    bar(minutes_late, 0, 5, 20) AS chart
FROM fct_tides_stop_visits
WHERE service_date = '2026-01-24'
    AND schedule_departure_time BETWEEN '2026-01-24 05:00' AND '2026-01-24 15:59'
GROUP BY hour_of_day
ORDER BY hour_of_day;
```

```
┌─────────────┬────────┬──────────────┬──────────────────────┐
│ hour_of_day │ visits │ minutes_late │        chart         │
│    int64    │ int64  │    double    │       varchar        │
├─────────────┼────────┼──────────────┼──────────────────────┤
│           5 │   2118 │          1.1 │ ████▍                │
│           6 │   6714 │          1.3 │ █████▏               │
│           7 │   8231 │          1.4 │ █████▌               │
│           8 │   8527 │          1.6 │ ██████▍              │
│           9 │   8834 │          2.0 │ ████████             │
│          10 │   8916 │          2.1 │ ████████▍            │
│          11 │   9111 │          2.5 │ ██████████           │
│          12 │   9079 │          3.1 │ ████████████▍        │
│          13 │   9057 │          2.9 │ ███████████▌         │
│          14 │   9097 │          3.4 │ █████████████▌       │
│          15 │   8319 │          3.3 │ █████████████▏       │
└─────────────┴────────┴──────────────┴──────────────────────┘
  11 rows                                          4 columns
```

Typical lateness grows from about 1 minute in the early morning to over 3 minutes by mid-afternoon.

**To see the trip on a map**, save its path as GeoJSON, then drop the file onto [geojson.io](https://geojson.io/):

```sql
COPY (SELECT path FROM trip_legs) TO 'data/trip_path.geojson' (FORMAT gdal, DRIVER 'GeoJSON');
```

## Step 7: What Makes It Fast?

There are two ways a spatial query can be fast: **compare less**, or **read less**. Try each one.

### Compare less: the spatial join

Take one hour of paths from the whole fleet and every stop in the system:

```sql
CREATE TEMP TABLE noon_legs AS
SELECT
    ST_MakeLine(geometry, lead(geometry) OVER (
        PARTITION BY vehicle_id, trip_id ORDER BY vehicle_timestamp
    )) AS path
FROM stg_vehicle_positions
WHERE trip_id != ''
    AND vehicle_timestamp BETWEEN '2026-01-24 12:00' AND '2026-01-24 13:00'
QUALIFY path IS NOT NULL;

CREATE TEMP TABLE all_stops AS
SELECT stop_id, geometry
FROM stg_schedule_stops
WHERE partition_date = '2026-01-24';
```

That is 14,529 paths and 4,717 stops, or 68 million possible pairs. Here are two ways to ask the same question. (`0.0006` is in degrees, roughly 53 to 67 meters here.)

```sql
.timer on

SELECT count(*) AS pairs
FROM noon_legs JOIN all_stops ON ST_DWithin(path, geometry, 0.0006);

SELECT count(*) AS pairs
FROM noon_legs JOIN all_stops ON ST_Distance(path, geometry) <= 0.0006;

.timer off
```

(`.timer` works in the command line tool. In the UI, skip those lines and read the time it shows.)

| Join condition | Pairs found | Time |
| --- | --- | --- |
| `ST_DWithin(path, geometry, 0.0006)` | 50,565 | 0.05 seconds |
| `ST_Distance(path, geometry) <= 0.0006` | 50,565 | about 5 seconds |

Same answer, more than 100 times faster. DuckDB recognizes `ST_DWithin` as a spatial join, so it builds an index of where the stops are and checks each path against only the ones nearby. It doesn't recognize the second form, so it measures all 68 million pairs. Put `EXPLAIN` in front of each query and look for `SPATIAL_JOIN` and `BLOCKWISE_NL_JOIN`.

The shortcut is easy to lose. When we first wrote the model, its join also said "and the dates match". DuckDB then matched on dates and tested every pair, and the model took over a minute instead of about 10 seconds.

### Read less: skipping parts of the file

A Parquet file is split into chunks called **row groups**, and each one can record the smallest and largest value it holds. If you only want downtown Oakland, DuckDB could skip every row group that lies somewhere else. Can it do that here?

```sql
WITH boxes AS (
    SELECT
        row_group_id,
        min(stats_min_value::double) FILTER (path_in_schema = 'longitude') AS west,
        max(stats_max_value::double) FILTER (path_in_schema = 'longitude') AS east,
        min(stats_min_value::double) FILTER (path_in_schema = 'latitude') AS south,
        max(stats_max_value::double) FILTER (path_in_schema = 'latitude') AS north
    FROM parquet_metadata('data/vehicle_positions/date=2026-01-24/*/data.parquet')
    WHERE path_in_schema IN ('longitude', 'latitude')
    GROUP BY row_group_id
)
SELECT
    count(*) AS row_groups,
    count(*) FILTER (
        west <= -122.2665 AND east >= -122.2735 AND south <= 37.806 AND north >= 37.801
    ) AS touching_downtown
FROM boxes;
```

```
┌────────────┬───────────────────┐
│ row_groups │ touching_downtown │
│   int64    │       int64       │
├────────────┼───────────────────┤
│       1442 │              1442 │
└────────────┴───────────────────┘
```

**No. Nothing can be skipped.** The file is in time order, and each row group is one snapshot of the whole fleet. Every one has a bus downtown, or at least buses on all sides of it. (The archive also doesn't record a box for the `geometry` column, for the same reason: it wouldn't help.)

To skip by place, rows that are close on the map must be close in the file. Make two copies, one sorted by time and one by place:

```sql
COPY (
    FROM read_parquet('data/vehicle_positions/date=2026-01-24/*/data.parquet')
    ORDER BY feed_timestamp
) TO 'data/sorted_by_time.parquet'
(ROW_GROUP_SIZE 5000, COMPRESSION zstd, GEOPARQUET_VERSION 'BOTH');

COPY (
    FROM read_parquet('data/vehicle_positions/date=2026-01-24/*/data.parquet')
    -- a Hilbert curve gives nearby points nearby numbers
    ORDER BY ST_Hilbert(geometry, {'min_x': -122.5, 'min_y': 37.4, 'max_x': -121.8, 'max_y': 38.1}::BOX_2D)
) TO 'data/sorted_by_place.parquet'
(ROW_GROUP_SIZE 5000, COMPRESSION zstd, GEOPARQUET_VERSION 'BOTH');

SELECT
    file_name,
    count(*) AS row_groups,
    count(*) FILTER (
        geo_bbox.xmin <= -122.2665 AND geo_bbox.xmax >= -122.2735
        AND geo_bbox.ymin <= 37.806 AND geo_bbox.ymax >= 37.801
    ) AS touching_downtown
FROM parquet_metadata('data/sorted_by_*.parquet')
WHERE path_in_schema = 'geometry'
GROUP BY file_name
ORDER BY file_name;
```

```
┌──────────────────────────────┬────────────┬───────────────────┐
│          file_name           │ row_groups │ touching_downtown │
│           varchar            │   int64    │       int64       │
├──────────────────────────────┼────────────┼───────────────────┤
│ data/sorted_by_place.parquet │         45 │                 5 │
│ data/sorted_by_time.parquet  │         45 │                45 │
└──────────────────────────────┴────────────┴───────────────────┘
```

Now run the same downtown query on all three files:

```sql
SELECT count(*) AS positions, count(DISTINCT vehicle_id) AS vehicles
FROM 'data/sorted_by_place.parquet'
WHERE geometry && ST_MakeEnvelope(-122.2735, 37.801, -122.2665, 37.806);
```

All three give 5,132 positions from 182 vehicles. These are the middle times of 21 runs, with 4 threads:

| File | Row groups read | Time |
| --- | --- | --- |
| As published (in time order, one row group per snapshot) | 1,442 of 1,442 | 378 ms |
| Copy sorted by time, bigger row groups | 45 of 45 | 43 ms |
| Copy sorted by place, bigger row groups | 5 of 45 | 14 ms |

Read this table with care. Most of the gain comes from having fewer, bigger row groups, which has nothing to do with location. Sorting by place then makes the query about 3 times faster again. It has a price: the copy sorted by place is 7.5 MB, against 5.2 MB for the one sorted by time, because neighboring rows have less in common.

Sorting by place also wouldn't help our stop visits model, which needs the whole city. **What makes the lesson's query fast is the spatial join, not skipping.** Sort by place when you ask about one small area again and again.

## What This Table Can't Tell You

- **Times are estimates.** This feed was saved once a minute. Between pings we assume a steady speed, but buses stop and start, so a time can be off by tens of seconds. Don't use these times to grade a single trip as "30 seconds late".
- **Passing isn't stopping.** When `dwell` is empty, no ping landed at the stop, and we can't tell if the bus opened its doors.
- **Dwell is approximate.** When it isn't empty, it covers only the time between pings and estimated passes near the stop.
- **Corners get cut.** Straight lines miss some stops near turns, as you saw in step 6.
- **30 meters is a choice.** GPS is often off by several meters, more between tall buildings. A smaller radius misses real visits. A bigger one confuses stops that are close together and stretches out dwell times.
- **Trips that pass a stop twice are unreliable.** We match by place, not direction, so on an out-and-back street or a loop we can pick the wrong pass. In this file, about 1 visit in 160 is out of order with the stop before it.
- **It trusts the feed's trip IDs.** If a bus reports the wrong trip, its visits are wrong or missing. Feeds that leave out `start_date` give no visits at all.

## Try Next

- **Change the radius** and see what you gain and lose:

  ```bash
  uv run dbt run --select int_tides_stop_visits --vars 'stop_radius_meters: 50'
  ```

- **Try a feed that is saved more often.** Most feeds in the archive are saved every 20 seconds, which should leave shorter gaps to guess across. Check the size with `--list` first, since some feeds are large. See [Downloading Data](../downloading_data.md).
- **Fix the corners.** The schedule also has a `shapes` file with each route's real path. How would you use it in place of a straight line?
