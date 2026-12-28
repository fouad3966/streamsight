"""The whole job against a real PostgreSQL server, with files in place of Kafka."""

from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from conftest import frame, person

pytest.importorskip("pyspark")
pytest.importorskip("psycopg")

from streamsight.config import Settings  # noqa: E402
from streamsight.store import Store  # noqa: E402
from streamsight.stream_job import read_files, run  # noqa: E402

pytestmark = pytest.mark.integration
START = datetime(2026, 1, 1, tzinfo=UTC)


def metric(window: int, average: float) -> tuple[Any, ...]:
    start = START + timedelta(seconds=10 * window)
    return ("cam-1", "left", start, start + timedelta(seconds=10), average, 3, 50, 2.0, False)


def test_writing_a_window_again_replaces_it(database_url: str) -> None:
    store = Store(database_url)
    store.create_tables()
    store.save_metrics([metric(0, 1.0), metric(1, 1.0)])
    store.save_metrics([metric(1, 1.5)])
    assert [row["avg_people"] for row in store.recent_metrics(10)] == [1.0, 1.5]
    assert [row["avg_people"] for row in store.recent_metrics(1)] == [1.5]


def test_job_stores_metrics_and_rejected_events(
    spark: Any, database_url: str, write_batches: Any, tmp_path: Path
) -> None:
    zones = tmp_path / "zones.yaml"
    zones.write_text(
        "zones: [{id: left, camera_id: cam-1, crowd_threshold: 1,"
        " polygon: [[0, 0], [0.5, 0], [0.5, 1], [0, 1]]}]",
        encoding="utf-8",
    )
    folder = write_batches(
        [frame(0, 1), person(0, 1), "broken\x00message"],
        [frame(1, 2), person(1, 2)],
        [frame(2, 60)],
    )
    settings = Settings(
        database_url=database_url, zones_file=str(zones), checkpoint_dir=str(tmp_path / "state")
    )
    run(read_files(spark, str(folder)), settings, once=True)

    store = Store(database_url)
    [row] = store.recent_metrics(10)
    assert (row["zone_id"], row["window_start"]) == ("left", START)
    assert (row["avg_people"], row["peak_people"], row["frames"]) == (1.0, 1, 2)
    assert row["crowded"] is True
    assert [entry["events"] for entry in store.rejected_summary()] == [1]

    # A second run with the same checkpoint has nothing new to read and changes nothing.
    run(read_files(spark, str(folder)), settings, once=True)
    assert len(store.recent_metrics(10)) == 1
    assert [entry["events"] for entry in store.rejected_summary()] == [1]


def test_replay_without_checkpoint_does_not_add_rows(
    spark: Any, database_url: str, write_batches: Any, tmp_path: Path
) -> None:
    folder = write_batches([frame(0, 1), "broken"], [frame(1, 60)])
    zones = str(Path(__file__).parent.parent / "config" / "zones.yaml")
    for attempt in ("first", "second"):
        settings = Settings(
            database_url=database_url, zones_file=zones, checkpoint_dir=str(tmp_path / attempt)
        )
        run(read_files(spark, str(folder)), settings, once=True)
    store = Store(database_url)
    assert len(store.recent_metrics(10)) == 3  # one per zone
    assert [entry["events"] for entry in store.rejected_summary()] == [1]
