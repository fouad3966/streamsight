"""All streaming logic, as pure functions: DataFrame in, DataFrame out.

Nothing here knows about Kafka or Postgres, so every function can be tested with files.

Expected input ("raw events"), whatever the source is:

    value        string     the message body
    ingest_time  timestamp  when the message reached the broker (or the file was written)
    source_ref   string     where the message came from, unique per message
"""

from functools import reduce

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from streamsight.events import SCHEMA_VERSION
from streamsight.zones import Zone

EVENT_SCHEMA = """
    schema_version INT, kind STRING, event_id STRING, camera_id STRING, session_id STRING,
    frame_index LONG, event_time TIMESTAMP, label STRING, confidence DOUBLE,
    box STRUCT<x1: DOUBLE, y1: DOUBLE, x2: DOUBLE, y2: DOUBLE>
"""


def parse_events(raw: DataFrame, max_future_seconds: int) -> DataFrame:
    """Parse the JSON and add ``error``: null for a good event, else the reason."""
    parsed = raw.select(
        "value", "ingest_time", "source_ref", F.from_json("value", EVENT_SCHEMA).alias("event")
    ).select("value", "ingest_time", "source_ref", "event.*")

    required = ("schema_version", "event_id", "camera_id", "session_id", "frame_index")
    missing = reduce(lambda a, b: a | b, [F.col(name).isNull() for name in required])
    box_ok = (
        (F.col("box.x1") >= 0)
        & (F.col("box.x1") < F.col("box.x2"))
        & (F.col("box.x2") <= 1)
        & (F.col("box.y1") >= 0)
        & (F.col("box.y1") < F.col("box.y2"))
        & (F.col("box.y2") <= 1)
    )
    detection_ok = F.col("label").isNotNull() & F.col("confidence").between(0, 1) & box_ok
    latest_allowed = F.col("ingest_time") + F.make_interval(secs=F.lit(max_future_seconds))

    error = (
        F.when(missing, "not valid JSON or a required field is missing")
        .when(F.col("schema_version") != SCHEMA_VERSION, "unknown schema version")
        .when(F.col("event_time").isNull(), "missing or invalid event_time")
        # One event dated next year would push the watermark there, and every normal
        # event after it would be dropped as late.
        .when(F.col("event_time") > latest_allowed, "event_time is in the future")
        .when(~F.coalesce(F.col("kind").isin("frame", "detection"), F.lit(False)), "unknown kind")
        .when(
            (F.col("kind") == "detection") & ~F.coalesce(detection_ok, F.lit(False)),
            "invalid detection fields",
        )
    )
    return parsed.withColumn("error", error)


def valid_events(parsed: DataFrame) -> DataFrame:
    return parsed.where(F.col("error").isNull()).drop("error", "value", "ingest_time", "source_ref")


def rejected_events(parsed: DataFrame) -> DataFrame:
    # Postgres text cannot hold NUL characters. Without this, one bad message would make
    # every retry of its batch fail.
    clean = F.regexp_replace("value", "\\x00", "")
    return parsed.where(F.col("error").isNotNull()).select(
        "source_ref", "ingest_time", "error", F.substring(clean, 1, 2000).alias("value")
    )


def deduplicate(events: DataFrame, watermark_seconds: int) -> DataFrame:
    """Set the watermark and keep the first event of each id.

    Spark forgets an id once the watermark has passed it. A copy that arrives after that
    is itself late, so the later steps drop it anyway.
    """
    return events.withWatermark(
        "event_time", f"{watermark_seconds} seconds"
    ).dropDuplicatesWithinWatermark(["event_id"])


def zone_contains(zone: Zone, x: Column, y: Column) -> Column:
    """Zone.contains as a Spark expression, so no Python UDF is needed."""
    crossings = [
        F.when(
            ((F.lit(y1) > y) != (F.lit(y2) > y))
            & (x > F.lit(x1) + (y - F.lit(y1)) * F.lit((x2 - x1) / (y2 - y1))),
            1,
        ).otherwise(0)
        for (x1, y1), (x2, y2) in zone.edges()
        if y1 != y2  # a horizontal edge is never crossed
    ]
    return reduce(lambda a, b: a + b, crossings) % 2 == 1


def zone_hits(events: DataFrame, zones: list[Zone]) -> DataFrame:
    """One row per (event, zone) that matters.

    A frame event gives people=0 for every zone of its camera, so empty zones still count.
    A person gives people=1 for each zone their feet are in.
    """
    feet_x = (F.col("box.x1") + F.col("box.x2")) / 2
    feet_y = F.col("box.y2")

    def hit(zone: Zone) -> Column:
        is_person = (F.col("kind") == "detection") & (F.col("label") == "person")
        people = F.when(F.col("kind") == "frame", 0).when(
            is_person & zone_contains(zone, feet_x, feet_y), 1
        )
        same_camera = F.col("camera_id") == zone.camera_id
        return F.when(
            same_camera & people.isNotNull(),
            F.struct(
                F.lit(zone.id).alias("zone_id"),
                F.lit(zone.crowd_threshold).alias("crowd_threshold"),
                people.alias("people"),
            ),
        )

    return (
        events.withColumn("hit", F.explode(F.array(*[hit(zone) for zone in zones])))
        .where(F.col("hit").isNotNull())
        .select("event_time", "camera_id", "session_id", "frame_index", "hit.*")
    )


def window_metrics(hits: DataFrame, window_seconds: int) -> DataFrame:
    """People per frame first, then average and peak per window.

    Two steps are needed: the peak is a maximum over frames, so the frames must be
    counted before the window can be summarised.
    """
    size = f"{window_seconds} seconds"
    zone_keys = ["camera_id", "zone_id", "crowd_threshold"]
    per_frame = hits.groupBy(
        F.window("event_time", size), *zone_keys, "session_id", "frame_index"
    ).agg(F.sum("people").alias("people"))
    return (
        per_frame.groupBy(F.window(F.window_time("window"), size), *zone_keys)
        .agg(
            F.avg("people").alias("avg_people"),
            F.max("people").alias("peak_people"),
            F.count("*").alias("frames"),
        )
        .select(
            "camera_id",
            "zone_id",
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.round("avg_people", 3).alias("avg_people"),
            "peak_people",
            "frames",
            "crowd_threshold",
            (F.col("avg_people") >= F.col("crowd_threshold")).alias("crowded"),
        )
    )


def build_metrics(
    parsed: DataFrame, zones: list[Zone], window_seconds: int, watermark_seconds: int
) -> DataFrame:
    """The whole path from parsed events to one row per zone and window."""
    events = deduplicate(valid_events(parsed), watermark_seconds)
    return window_metrics(zone_hits(events, zones), window_seconds)
