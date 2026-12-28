{% docs tides_sv_actual_arrival_time %}
Time the vehicle arrived at the stop.

Estimated from positions: the first time the vehicle's path came within the stop radius. At the first stop of a trip this is often well before the scheduled time, because the vehicle waits there.

**TIDES Specification:**
- Type: datetime
{% enddocs %}

{% docs tides_sv_actual_departure_time %}
Time the vehicle left the stop.

Estimated from positions: the last time the vehicle's path came within the stop radius. It equals the arrival time when the vehicle was only seen passing by.

**TIDES Specification:**
- Type: datetime
{% enddocs %}

{% docs tides_sv_schedule_arrival_time %}
Scheduled arrival time at the stop, from GTFS `stop_times.arrival_time`. NULL if the schedule gives no time for this stop.

**TIDES Specification:**
- Type: datetime
{% enddocs %}

{% docs tides_sv_schedule_departure_time %}
Scheduled departure time from the stop, from GTFS `stop_times.departure_time`. NULL if the schedule gives no time for this stop.

**TIDES Specification:**
- Type: datetime
{% enddocs %}

{% docs tides_sv_dwell %}
Seconds the vehicle spent at the stop.

This is the time spent within the stop radius, so it can include slowing down and pulling away. NULL when no position was reported at the stop, because then we can't tell whether the vehicle stopped.

**TIDES Specification:**
- Type: integer (minimum: 0)
{% enddocs %}
