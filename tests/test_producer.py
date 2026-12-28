import json
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("confluent_kafka")
cv2 = pytest.importorskip("cv2")

import numpy as np  # noqa: E402
from confluent_kafka import Consumer, Producer  # noqa: E402

from streamsight.events import Box, Detection  # noqa: E402
from streamsight.producer import Frame, read_frames, run  # noqa: E402
from streamsight.sinks import JsonLinesSink, KafkaSink  # noqa: E402

START = datetime(2026, 1, 1, tzinfo=UTC)


class FakeDetector:
    """Finds as many people as the frame index says."""

    def detect(self, image: Any) -> list[Detection]:
        return [Detection("person", 0.9, Box(0.1, 0.1, 0.2, 0.2))] * int(image)


def frames() -> Iterator[Frame]:
    return (Frame(index, index / 10, index) for index in range(4))


@pytest.fixture
def video(tmp_path: Path) -> str:
    path = str(tmp_path / "video.avi")
    writer = cv2.VideoWriter(path, cv2.VideoWriter_fourcc(*"MJPG"), 10, (64, 48))
    for _ in range(6):
        writer.write(np.zeros((48, 64, 3), np.uint8))
    writer.release()
    return path


def test_stride_and_time(video: str) -> None:
    found = [(frame.index, frame.seconds) for frame in read_frames(video, stride=2)]
    assert found == [(0, 0.0), (2, 0.2), (4, 0.4)]


def test_looping_keeps_index_and_time_growing(video: str) -> None:
    stream = read_frames(video, stride=2, loop=True)
    assert [next(stream).index for _ in range(5)] == [0, 2, 4, 6, 8]


def test_missing_video_gives_a_clear_error() -> None:
    with pytest.raises(RuntimeError, match="cannot read video"):
        next(read_frames("missing.avi", 1))


def test_json_lines_sink(tmp_path: Path) -> None:
    with JsonLinesSink(tmp_path, events_per_file=4) as sink:
        totals = run(frames(), FakeDetector(), sink, "cam-1", START, realtime=False)
    assert (totals.frames, totals.detections) == (4, 6)
    files = sorted(tmp_path.iterdir())
    assert [len(path.read_text().splitlines()) for path in files] == [4, 4, 2]


@pytest.mark.integration
def test_events_travel_through_a_kafka_broker() -> None:
    """Uses the mock broker built into librdkafka: the real client and wire protocol."""
    host = Producer({"bootstrap.servers": "unused:1", "test.mock.num.brokers": 1})
    broker = next(iter(host.list_topics(timeout=10).brokers.values()))
    address = f"{broker.host}:{broker.port}"

    with KafkaSink(address, "detections") as sink:
        run(frames(), FakeDetector(), sink, "cam-1", START, realtime=False)

    consumer = Consumer(
        {"bootstrap.servers": address, "group.id": "test", "auto.offset.reset": "earliest"}
    )
    consumer.subscribe(["detections"])
    messages = []
    for _ in range(60):
        message = consumer.poll(0.5)
        if message is not None and message.error() is None:
            messages.append(message)
        if len(messages) == 10:
            break
    consumer.close()

    assert {message.key() for message in messages} == {b"cam-1"}
    assert len({message.partition() for message in messages}) == 1
    events = [json.loads(message.value()) for message in messages]
    assert [event["frame_index"] for event in events] == [0, 1, 1, 2, 2, 2, 3, 3, 3, 3]
    assert len({event["event_id"] for event in events}) == 10


@pytest.mark.integration
def test_undelivered_events_are_reported() -> None:
    sink = KafkaSink("127.0.0.1:1", "detections", {"message.timeout.ms": 500})
    with pytest.raises(RuntimeError, match="failed"):
        run(frames(), FakeDetector(), sink, "cam-1", START, realtime=False)
        sink.close()
