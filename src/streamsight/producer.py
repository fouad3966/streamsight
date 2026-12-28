"""Reads a video, detects people and publishes events."""

import argparse
import logging
import time
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

import cv2

from streamsight.config import Settings
from streamsight.events import Detection, events_for_frame
from streamsight.sinks import JsonLinesSink, KafkaSink, Sink

log = logging.getLogger("streamsight.producer")


class Detector(Protocol):
    def detect(self, image: Any) -> list[Detection]: ...


@dataclass(frozen=True)
class Frame:
    index: int
    seconds: float  # position in the video, or since the first pass when looping
    image: Any


@dataclass
class Totals:
    frames: int = 0
    detections: int = 0


def read_frames(path: str, stride: int, loop: bool = False) -> Iterator[Frame]:
    """Yield every ``stride``-th frame. Index and time keep growing when looping."""
    index = 0
    while True:
        capture = cv2.VideoCapture(path)
        fps = capture.get(cv2.CAP_PROP_FPS)
        if not capture.isOpened() or fps <= 0:
            raise RuntimeError(f"cannot read video: {path}")
        first = index
        try:
            while capture.grab():  # grab() skips a frame without decoding it fully
                if index % stride == 0:
                    ok, image = capture.retrieve()
                    if ok:
                        yield Frame(index, index / fps, image)
                index += 1
        finally:
            capture.release()
        if index == first:
            raise RuntimeError(f"video has no frames: {path}")
        if not loop:
            return


def run(
    frames: Iterator[Frame],
    detector: Detector,
    sink: Sink,
    camera_id: str,
    start: datetime,
    realtime: bool,
) -> Totals:
    """Main loop. Event time is start + position in the video, never the time of sending."""
    session_id = start.astimezone(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    totals = Totals()
    clock_start = time.monotonic()
    for frame in frames:
        if realtime:
            time.sleep(max(0.0, clock_start + frame.seconds - time.monotonic()))
        found = detector.detect(frame.image)
        moment = start + timedelta(seconds=frame.seconds)
        for event in events_for_frame(camera_id, session_id, frame.index, moment, found):
            sink.send(event)
        totals.frames += 1
        totals.detections += len(found)
        if totals.frames % 100 == 0:
            log.info("%d frames, %d detections", totals.frames, totals.detections)
    return totals


def _parse_time(text: str) -> datetime:
    moment = datetime.fromisoformat(text)
    if moment.tzinfo is None:
        raise argparse.ArgumentTypeError("add a time zone, for example 2026-01-01T00:00:00Z")
    return moment


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", help="write JSON Lines files here instead of Kafka")
    parser.add_argument("--start-time", type=_parse_time, help="event time of the first frame")
    parser.add_argument("--realtime", action="store_true", help="play at the speed of the video")
    parser.add_argument("--loop", action="store_true", help="restart the video when it ends")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")

    from streamsight.detector import YoloDetector  # slow import (PyTorch), so only when needed

    settings = Settings.from_env()
    detector = YoloDetector(settings.model_path, settings.confidence)
    sink = (
        JsonLinesSink(args.output_dir)
        if args.output_dir
        else KafkaSink(settings.kafka_bootstrap, settings.kafka_topic)
    )
    with sink:
        totals = run(
            read_frames(settings.video_path, settings.frame_stride, args.loop),
            detector,
            sink,
            settings.camera_id,
            args.start_time or datetime.now(UTC),
            args.realtime,
        )
    log.info("done: %d frames, %d detections", totals.frames, totals.detections)


if __name__ == "__main__":
    main()
