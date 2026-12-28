"""PostgreSQL: tables, idempotent writes and the queries of the dashboard."""

from collections.abc import Iterable
from typing import Any

import psycopg
from psycopg.rows import dict_row

SCHEMA = """
CREATE TABLE IF NOT EXISTS zone_metrics (
    camera_id       text             NOT NULL,
    zone_id         text             NOT NULL,
    window_start    timestamptz      NOT NULL,
    window_end      timestamptz      NOT NULL,
    avg_people      double precision NOT NULL,
    peak_people     integer          NOT NULL,
    frames          integer          NOT NULL,
    crowd_threshold double precision NOT NULL,
    crowded         boolean          NOT NULL,
    written_at      timestamptz      NOT NULL DEFAULT now(),
    PRIMARY KEY (camera_id, zone_id, window_start)
);
CREATE INDEX IF NOT EXISTS zone_metrics_window ON zone_metrics (window_start DESC);
CREATE TABLE IF NOT EXISTS rejected_events (
    source_ref  text        PRIMARY KEY,
    ingest_time timestamptz NOT NULL,
    error       text        NOT NULL,
    value       text
);
"""

METRIC_COLUMNS = (
    "camera_id",
    "zone_id",
    "window_start",
    "window_end",
    "avg_people",
    "peak_people",
    "frames",
    "crowd_threshold",
    "crowded",
)
REJECTED_COLUMNS = ("source_ref", "ingest_time", "error", "value")

# Spark may run a batch again after a crash. Writing the same key twice must not
# add a second row, so metrics are replaced and rejected events are kept once.
UPSERT_METRIC = """
INSERT INTO zone_metrics (camera_id, zone_id, window_start, window_end, avg_people,
                          peak_people, frames, crowd_threshold, crowded)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (camera_id, zone_id, window_start) DO UPDATE SET
    window_end = EXCLUDED.window_end,
    avg_people = EXCLUDED.avg_people,
    peak_people = EXCLUDED.peak_people,
    frames = EXCLUDED.frames,
    crowd_threshold = EXCLUDED.crowd_threshold,
    crowded = EXCLUDED.crowded,
    written_at = now()
"""
INSERT_REJECTED = """
INSERT INTO rejected_events (source_ref, ingest_time, error, value)
VALUES (%s, %s, %s, %s) ON CONFLICT (source_ref) DO NOTHING
"""


class Store:
    def __init__(self, database_url: str) -> None:
        self._url = database_url

    def create_tables(self) -> None:
        with psycopg.connect(self._url) as connection:
            connection.execute(SCHEMA)

    def _write(self, statement: str, rows: Iterable[tuple[Any, ...]]) -> None:
        # The connection block is one transaction: all rows of a batch, or none.
        with psycopg.connect(self._url) as connection, connection.cursor() as cursor:
            cursor.executemany(statement, rows)

    def save_metrics(self, rows: Iterable[tuple[Any, ...]]) -> None:
        self._write(UPSERT_METRIC, rows)

    def save_rejected(self, rows: Iterable[tuple[Any, ...]]) -> None:
        self._write(INSERT_REJECTED, rows)

    def _read(self, query: str, *values: object) -> list[dict[str, Any]]:
        with (
            psycopg.connect(self._url, connect_timeout=5) as connection,
            connection.cursor(row_factory=dict_row) as cursor,
        ):
            return cursor.execute(query, values).fetchall()

    def recent_metrics(self, windows: int) -> list[dict[str, Any]]:
        """Metrics of the latest ``windows`` windows, oldest first."""
        return self._read(
            """
            SELECT * FROM zone_metrics WHERE window_start IN (
                SELECT DISTINCT window_start FROM zone_metrics
                ORDER BY window_start DESC LIMIT %s
            ) ORDER BY window_start, camera_id, zone_id
            """,
            windows,
        )

    def rejected_summary(self) -> list[dict[str, Any]]:
        return self._read(
            "SELECT error, count(*) AS events FROM rejected_events GROUP BY error ORDER BY 2 DESC"
        )
