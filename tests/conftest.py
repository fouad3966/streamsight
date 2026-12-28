import json
import os
import sys
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from streamsight.zones import Zone

# Spark must start its Python workers with the interpreter that runs the tests.
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

# Left half and right half of the image.
LEFT = Zone("left", "cam-1", 2, ((0, 0), (0.5, 0), (0.5, 1), (0, 1)))
RIGHT = Zone("right", "cam-1", 2, ((0.5, 0), (1, 0), (1, 1), (0.5, 1)))


@pytest.fixture(scope="session")
def spark() -> Iterator[Any]:
    pyspark_sql = pytest.importorskip("pyspark.sql")
    session = (
        pyspark_sql.SparkSession.builder.master("local[2]")
        .config("spark.sql.shuffle.partitions", 2)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", False)
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def zones() -> list[Zone]:
    return [LEFT, RIGHT]


def frame(index: int, second: float, session: str = "s1", **changes: Any) -> dict[str, Any]:
    """A frame event ``second`` seconds after 2026-01-01T00:00:00Z."""
    return {
        "schema_version": 1,
        "kind": "frame",
        "event_id": f"cam-1/{session}/{index}/frame",
        "camera_id": "cam-1",
        "session_id": session,
        "frame_index": index,
        "event_time": f"2026-01-01T00:{int(second // 60):02d}:{second % 60:06.3f}Z",
        **changes,
    }


def person(
    index: int, second: float, number: int = 0, x: float = 0.25, session: str = "s1", **changes: Any
) -> dict[str, Any]:
    """A person whose feet are at (x, 0.5)."""
    event = frame(index, second, session)
    event |= {
        "kind": "detection",
        "event_id": f"cam-1/{session}/{index}/{number}",
        "label": "person",
        "confidence": 0.9,
        "box": {"x1": x - 0.05, "y1": 0.2, "x2": x + 0.05, "y2": 0.5},
    }
    return event | changes


Batch = list[dict[str, Any] | str]


@pytest.fixture
def write_batches(tmp_path: Path) -> Callable[..., Path]:
    """Write each batch to its own file, dated so that Spark reads them in this order."""

    def write(*batches: Batch) -> Path:
        folder = tmp_path / "events"
        folder.mkdir()
        for number, batch in enumerate(batches):
            lines = [item if isinstance(item, str) else json.dumps(item) for item in batch]
            path = folder / f"{number:03d}.jsonl"
            path.write_text("\n".join(lines) + "\n", encoding="utf-8")
            # 2026-01-02, one day after the events, so none of them is "in the future".
            os.utime(path, (1767312000 + number, 1767312000 + number))
        return folder

    return write


@pytest.fixture
def database_url() -> str:
    url = os.environ.get("STREAMSIGHT_TEST_DATABASE_URL")
    if not url:
        pytest.skip("set STREAMSIGHT_TEST_DATABASE_URL to run the PostgreSQL tests")
    import psycopg

    with psycopg.connect(url) as connection:
        connection.execute("DROP TABLE IF EXISTS zone_metrics, rejected_events")
    return url
