import json
from datetime import UTC, datetime, timedelta, timezone

import pytest

from streamsight.events import Box, Detection, events_for_frame, format_time

START = datetime(2026, 1, 1, tzinfo=UTC)
PERSON = Detection("person", 0.87654, Box(0.1, 0.2, 0.3, 0.4))


def test_a_frame_without_people_still_gives_one_event() -> None:
    events = list(events_for_frame("cam-1", "s1", 7, START, []))
    assert [event.kind for event in events] == ["frame"]


def test_ids_are_unique_in_a_frame_and_stable_when_sent_again() -> None:
    first = [e.event_id for e in events_for_frame("cam-1", "s1", 7, START, [PERSON, PERSON])]
    again = [e.event_id for e in events_for_frame("cam-1", "s1", 7, START, [PERSON, PERSON])]
    assert first == again == ["cam-1/s1/7/frame", "cam-1/s1/7/0", "cam-1/s1/7/1"]


def test_json_format() -> None:
    detection = list(events_for_frame("cam-1", "s1", 7, START, [PERSON]))[1]
    assert json.loads(detection.to_json()) == {
        "schema_version": 1,
        "kind": "detection",
        "event_id": "cam-1/s1/7/0",
        "camera_id": "cam-1",
        "session_id": "s1",
        "frame_index": 7,
        "event_time": "2026-01-01T00:00:00.000Z",
        "label": "person",
        "confidence": 0.8765,
        "box": {"x1": 0.1, "y1": 0.2, "x2": 0.3, "y2": 0.4},
    }


def test_times_are_converted_to_utc_and_need_a_time_zone() -> None:
    algiers = timezone(timedelta(hours=1))
    assert format_time(datetime(2026, 1, 1, 1, tzinfo=algiers)) == "2026-01-01T00:00:00.000Z"
    with pytest.raises(ValueError):
        format_time(datetime(2026, 1, 1))


@pytest.mark.parametrize("box", [(0.3, 0.2, 0.1, 0.4), (-0.1, 0, 1, 1), (0, 0, 1, 1.1)])
def test_invalid_boxes_are_refused(box: tuple[float, float, float, float]) -> None:
    with pytest.raises(ValueError):
        Box(*box)
