"""The event format: what the producer writes and what the stream job reads.

Two kinds of event share one topic:

* ``detection``: one per detected object.
* ``frame``: one per processed frame, even when nothing was detected. Without it an
  empty frame would leave no trace and average occupancy would be too high.
"""

import json
from collections.abc import Iterable, Iterator
from dataclasses import asdict, dataclass
from datetime import UTC, datetime

SCHEMA_VERSION = 1


@dataclass(frozen=True)
class Box:
    """A bounding box in normalised coordinates (0 to 1)."""

    x1: float
    y1: float
    x2: float
    y2: float

    def __post_init__(self) -> None:
        if not (0 <= self.x1 < self.x2 <= 1 and 0 <= self.y1 < self.y2 <= 1):
            raise ValueError(f"invalid normalised box: {self}")


@dataclass(frozen=True)
class Detection:
    """What the detector returns for one object."""

    label: str
    confidence: float
    box: Box


@dataclass(frozen=True)
class Event:
    schema_version: int
    kind: str
    event_id: str
    camera_id: str
    session_id: str
    frame_index: int
    event_time: str
    label: str | None = None
    confidence: float | None = None
    box: Box | None = None

    def to_json(self) -> str:
        return json.dumps(asdict(self), separators=(",", ":"))


def format_time(moment: datetime) -> str:
    """ISO 8601 in UTC with milliseconds, for example 2026-01-01T00:00:00.000Z."""
    if moment.tzinfo is None:
        raise ValueError("event times must have a time zone")
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def events_for_frame(
    camera_id: str,
    session_id: str,
    frame_index: int,
    moment: datetime,
    detections: Iterable[Detection],
) -> Iterator[Event]:
    """Yield the frame event, then one event per detection.

    Ids are built only from where the event comes from. Sending the same frame twice
    gives the same ids, and this is what lets the stream job drop duplicates.
    """
    prefix = f"{camera_id}/{session_id}/{frame_index}"
    time = format_time(moment)
    yield Event(
        SCHEMA_VERSION, "frame", f"{prefix}/frame", camera_id, session_id, frame_index, time
    )
    for number, found in enumerate(detections):
        yield Event(
            SCHEMA_VERSION,
            "detection",
            f"{prefix}/{number}",
            camera_id,
            session_id,
            frame_index,
            time,
            found.label,
            round(found.confidence, 4),
            found.box,
        )
