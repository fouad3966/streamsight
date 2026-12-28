"""The streaming logic, run by a real Spark stream that reads one file per micro-batch."""

import json
import random
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from conftest import frame, person

pytest.importorskip("pyspark")

from pyspark.sql import functions as F  # noqa: E402

from streamsight import transforms  # noqa: E402
from streamsight.stream_job import read_files  # noqa: E402
from streamsight.zones import Zone  # noqa: E402

WINDOW = 10
WATERMARK = 5
# An event far enough ahead to close every window the tests look at.
CLOSE = frame(999, 60)

Metrics = dict[tuple[str, int], Any]


@pytest.fixture
def metrics(spark: Any, zones: list[Zone], tmp_path: Path) -> Callable[[Path], Metrics]:
    """Run the full pipeline over a folder. Returns {(zone, window start second): row}."""

    def run(folder: Path) -> Metrics:
        rows: list[Any] = []
        parsed = transforms.parse_events(read_files(spark, str(folder)), 60)
        query = (
            transforms.build_metrics(parsed, zones, WINDOW, WATERMARK)
            .writeStream.outputMode("append")
            .option("checkpointLocation", str(tmp_path / "checkpoint"))
            .foreachBatch(lambda batch, _id: rows.extend(batch.collect()))
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()
        result = {
            (row.zone_id, row.window_start.minute * 60 + row.window_start.second): row
            for row in rows
        }
        assert len(result) == len(rows), "each window must be written only once"
        return result

    return run


def test_average_peak_and_crowding(metrics: Any, write_batches: Any) -> None:
    result = metrics(
        write_batches(
            [frame(0, 1), person(0, 1, 0), person(0, 1, 1), person(0, 1, 2, x=0.75)],
            [frame(1, 2), person(1, 2, 0), person(1, 2, 1), person(1, 2, 2)],
            [CLOSE],
        )
    )
    left, right = result["left", 0], result["right", 0]
    assert (left.avg_people, left.peak_people, left.frames, left.crowded) == (2.5, 3, 2, True)
    assert (right.avg_people, right.peak_people, right.frames, right.crowded) == (0.5, 1, 2, False)


def test_empty_frames_lower_the_average(metrics: Any, write_batches: Any) -> None:
    result = metrics(write_batches([frame(0, 1), person(0, 1), frame(1, 2), frame(2, 3)], [CLOSE]))
    assert result["left", 0].avg_people == pytest.approx(0.333)
    assert result["right", 0].avg_people == 0


def test_windows_are_split_by_event_time(metrics: Any, write_batches: Any) -> None:
    result = metrics(
        write_batches([frame(0, 9.999), person(0, 9.999), frame(1, 10), person(1, 10)], [CLOSE])
    )
    assert result["left", 0].frames == 1
    assert result["left", 10].frames == 1


def test_duplicates_are_counted_once(metrics: Any, write_batches: Any) -> None:
    first = [frame(0, 1), person(0, 1), person(0, 1)]  # a copy in the same batch
    result = metrics(write_batches(first, first, [frame(1, 2)], [CLOSE]))  # and in the next
    assert (result["left", 0].peak_people, result["left", 0].frames) == (1, 2)


# Spark filters late rows with the watermark of the PREVIOUS batch and closes windows with
# the newest one. The extra batch before the late events makes the new watermark active.


def test_out_of_order_events_count_only_while_after_the_watermark(
    metrics: Any, write_batches: Any
) -> None:
    result = metrics(
        write_batches(
            [frame(0, 1), frame(1, 12)],  # watermark: 12 - 5 = 7 s, so window 0-10 stays open
            [frame(2, 12.5)],
            [frame(3, 2), person(3, 2), frame(4, 9), person(4, 9)],  # 2 s is late, 9 s is not
            [CLOSE],
        )
    )
    assert result["left", 0].frames == 2  # the frames at 1 s and 9 s
    assert result["left", 0].peak_people == 1


def test_late_event_does_not_change_a_closed_window(metrics: Any, write_batches: Any) -> None:
    result = metrics(
        write_batches(
            [frame(0, 1), person(0, 1)],
            [frame(1, 40)],
            [frame(2, 41)],
            [frame(3, 5), person(3, 5, 0), person(3, 5, 1)],  # 36 seconds late
            [CLOSE],
        )
    )
    assert (result["left", 0].frames, result["left", 0].peak_people) == (1, 1)


def test_restarted_producer_does_not_mix_its_frames_with_the_old_ones(
    metrics: Any, write_batches: Any
) -> None:
    result = metrics(
        write_batches(
            [frame(0, 1, "s1"), person(0, 1, session="s1")],
            [frame(0, 3, "s2"), person(0, 3, session="s2")],  # same frame index, new session
            [CLOSE],
        )
    )
    assert (result["left", 0].frames, result["left", 0].peak_people) == (2, 1)


def test_other_cameras_and_labels_are_ignored(metrics: Any, write_batches: Any) -> None:
    result = metrics(
        write_batches(
            [frame(0, 1), person(0, 1, 0, label="dog"), person(0, 1, 1, camera_id="cam-9")],
            [CLOSE],
        )
    )
    assert result["left", 0].peak_people == 0


BAD = {
    "not json": "not valid JSON or a required field is missing",
    json.dumps({"kind": "frame"}): "not valid JSON or a required field is missing",
    json.dumps(frame(1, 1, schema_version=2)): "unknown schema version",
    json.dumps(frame(1, 1, event_time="yesterday")): "missing or invalid event_time",
    json.dumps(frame(1, 1, event_time="2099-01-01T00:00:00Z")): "event_time is in the future",
    json.dumps(frame(1, 1, kind="party")): "unknown kind",
    json.dumps(frame(1, 1, kind=None)): "unknown kind",
    json.dumps(person(1, 1, confidence=1.5)): "invalid detection fields",
    json.dumps(person(1, 1, box=None)): "invalid detection fields",
    json.dumps(person(1, 1, box={"x1": 0.9, "y1": 0, "x2": 0.1, "y2": 1})): (
        "invalid detection fields"
    ),
}


def test_bad_messages_are_rejected_with_a_reason(spark: Any) -> None:
    good = [json.dumps(frame(0, 1)), json.dumps(person(0, 1))]
    raw = spark.createDataFrame(
        [(text, str(number)) for number, text in enumerate([*good, *BAD])],
        "value STRING, source_ref STRING",
    ).withColumn("ingest_time", F.lit("2026-01-02T00:00:00Z").cast("timestamp"))
    parsed = transforms.parse_events(raw, 60)
    rejected = {row.value: row.error for row in transforms.rejected_events(parsed).collect()}
    assert rejected == BAD
    assert transforms.valid_events(parsed).count() == len(good)


def test_nul_characters_are_removed_from_rejected_messages(spark: Any) -> None:
    raw = spark.createDataFrame([("a\x00b", "1")], "value STRING, source_ref STRING")
    parsed = transforms.parse_events(raw.withColumn("ingest_time", F.current_timestamp()), 60)
    assert transforms.rejected_events(parsed).first().value == "ab"


def test_bad_messages_do_not_disturb_the_metrics(metrics: Any, write_batches: Any) -> None:
    result = metrics(write_batches([*BAD, frame(0, 1), person(0, 1)], [frame(1, 2)], [CLOSE]))
    assert (result["left", 0].frames, result["left", 0].peak_people) == (2, 1)


def test_spark_and_python_agree_on_zones(spark: Any) -> None:
    generator = random.Random(7)
    zone = Zone(
        "l_shape",
        "cam-1",
        1,
        ((0.1, 0.1), (0.9, 0.2), (0.9, 0.4), (0.4, 0.4), (0.5, 0.9), (0.1, 0.9)),
    )
    points = [(generator.random(), generator.random()) for _ in range(2000)]
    points += list(zone.polygon)
    rows = (
        spark.createDataFrame(points, "x DOUBLE, y DOUBLE")
        .withColumn("inside", transforms.zone_contains(zone, F.col("x"), F.col("y")))
        .collect()
    )
    assert [row.inside for row in rows] == [zone.contains(row.x, row.y) for row in rows]
