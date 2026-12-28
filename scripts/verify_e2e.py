"""Counts people again in plain Python and compares the result with PostgreSQL.

    python scripts/verify_e2e.py data/events

It shares only Zone.contains with the pipeline: no Spark, no watermark, no SQL aggregation.
Use it after streamsight-producer --output-dir and streamsight-stream --input-dir --once.
"""

import json
import sys
from collections import defaultdict
from datetime import datetime
from pathlib import Path

from streamsight.config import Settings
from streamsight.store import Store
from streamsight.zones import load_zones


def main() -> None:
    settings = Settings.from_env()
    size = settings.window_seconds
    zones = load_zones(settings.zones_file)
    # (zone, window start) -> frame -> people
    counts: dict[tuple[str, int], dict[int, int]] = defaultdict(lambda: defaultdict(int))
    newest = 0.0
    for path in Path(sys.argv[1]).glob("*.jsonl"):
        for line in path.read_text(encoding="utf-8").splitlines():
            event = json.loads(line)
            seconds = datetime.fromisoformat(event["event_time"]).timestamp()
            newest = max(newest, seconds)
            for zone in zones:
                people = 0
                if event["kind"] == "detection":
                    box = event["box"]
                    people = int(zone.contains((box["x1"] + box["x2"]) / 2, box["y2"]))
                counts[zone.id, int(seconds // size * size)][event["frame_index"]] += people

    stored = {
        (row["zone_id"], int(row["window_start"].timestamp())): row
        for row in Store(settings.database_url).recent_metrics(1_000_000)
    }
    # Spark only writes windows that end before the watermark.
    finished = {
        k: v for k, v in counts.items() if k[1] + size <= newest - settings.watermark_seconds
    }
    assert stored.keys() == finished.keys(), "different windows"
    for key, frames in finished.items():
        row, values = stored[key], list(frames.values())
        expected = (round(sum(values) / len(values), 3), max(values), len(values))
        assert (row["avg_people"], row["peak_people"], row["frames"]) == expected, (key, row)
    print(f"OK: {len(finished)} stored windows match; {len(counts) - len(finished)} still open")


if __name__ == "__main__":
    main()
