"""Measures detection speed, stream throughput and mAP on this machine.

python scripts/benchmark.py detect
python scripts/benchmark.py stream
python scripts/benchmark.py map      (needs download_assets.py --coco128)
"""

import argparse
import statistics
import tempfile
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

from streamsight.config import Settings
from streamsight.events import Box, Detection, events_for_frame

SETTINGS = Settings.from_env()


def detect(runs: int = 3) -> None:
    """Time per frame of detect() only, on every 2nd frame of the video."""
    from streamsight.detector import YoloDetector
    from streamsight.producer import read_frames

    images = [frame.image for frame in read_frames(SETTINGS.video_path, SETTINGS.frame_stride)]
    detector = YoloDetector(SETTINGS.model_path, SETTINGS.confidence)
    for image in images[:10]:  # warm-up, not measured
        detector.detect(image)
    for run in range(1, runs + 1):
        times = []
        for image in images:
            start = time.perf_counter()
            detector.detect(image)
            times.append((time.perf_counter() - start) * 1000)
        times.sort()
        print(
            f"run {run}: {len(times)} frames, median {statistics.median(times):.1f} ms, "
            f"p95 {times[int(len(times) * 0.95)]:.1f} ms, {1000 / statistics.mean(times):.1f} fps"
        )


def stream(frames: int = 40_000, people: int = 9, files: int = 20) -> None:
    """Events per second through the whole transformation, from files, without a database."""
    from streamsight import transforms
    from streamsight.sinks import JsonLinesSink
    from streamsight.stream_job import create_session, read_files
    from streamsight.zones import load_zones

    spark = create_session()
    spark.sparkContext.setLogLevel("ERROR")
    zones = load_zones(SETTINGS.zones_file)
    start = datetime(2026, 1, 1, tzinfo=UTC)
    boxes = [Box(0.1 * n, 0.2, 0.1 * n + 0.05, 0.4) for n in range(people)]
    found = [Detection("person", 0.9, box) for box in boxes]
    total = frames * (people + 1)
    with tempfile.TemporaryDirectory() as folder:
        events = Path(folder) / "events"
        with JsonLinesSink(events, events_per_file=total // files) as sink:
            for index in range(frames):
                moment = start + timedelta(seconds=index / 10)
                for event in events_for_frame(SETTINGS.camera_id, "bench", index, moment, found):
                    sink.send(event)
        for run in range(1, 4):  # the first run includes JVM warm-up
            parsed = transforms.parse_events(read_files(spark, str(events)), 60)
            metrics = transforms.build_metrics(
                parsed, zones, SETTINGS.window_seconds, SETTINGS.watermark_seconds
            )
            begin = time.perf_counter()
            query = (
                metrics.writeStream.format("noop")
                .outputMode("append")
                .option("checkpointLocation", f"{folder}/checkpoint-{run}")
                .trigger(availableNow=True)
                .start()
            )
            query.awaitTermination()
            seconds = time.perf_counter() - begin
            read = sum(progress.numInputRows for progress in query.recentProgress)
            assert read == total, f"read {read} events, expected {total}"
            print(
                f"run {run}: {total} events in {len(query.recentProgress)} micro-batches, "
                f"{seconds:.1f} s, {total / seconds:.0f} events/s"
            )


def mean_average_precision() -> None:
    """mAP on coco128. These images are COCO TRAINING data: a sanity check, not an evaluation."""
    from ultralytics import YOLO

    root = Path("assets/coco128").resolve()
    if not root.exists():
        raise SystemExit("run: python scripts/download_assets.py --coco128")
    model = YOLO(SETTINGS.model_path)
    names = "\n".join(f"  {number}: {name}" for number, name in model.names.items())
    with tempfile.TemporaryDirectory() as folder:
        data = Path(folder) / "coco128.yaml"
        data.write_text(
            f"path: {root}\ntrain: images/train2017\nval: images/train2017\nnames:\n{names}\n",
            encoding="utf-8",
        )
        options = {"data": str(data), "device": "cpu", "imgsz": 640, "batch": 8, "workers": 0}
        result = model.val(**options, project=folder, plots=False, verbose=True)
    box = result.box
    person = list(box.ap_class_index).index(0)
    print(f"all 80 classes: mAP50-95 {box.map:.3f}, mAP50 {box.map50:.3f}")
    print(f"person only:    mAP50-95 {box.maps[0]:.3f}, mAP50 {box.ap50[person]:.3f}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Benchmarks. See the top of this file.")
    parser.add_argument("what", choices=["detect", "stream", "map"])
    choice = parser.parse_args().what
    {"detect": detect, "stream": stream, "map": mean_average_precision}[choice]()


if __name__ == "__main__":
    main()
