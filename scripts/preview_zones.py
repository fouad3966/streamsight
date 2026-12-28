"""Draws the zones on one frame of the video, to check zones.yaml by eye."""

import argparse
from pathlib import Path

import cv2
import numpy as np

from streamsight.config import Settings
from streamsight.zones import load_zones

COLOURS = [(224, 125, 37), (48, 114, 244), (148, 184, 0), (0, 166, 242)]  # BGR


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--frame", type=int, default=100)
    parser.add_argument("--output", default="data/zones_preview.jpg")
    args = parser.parse_args()
    settings = Settings.from_env()

    capture = cv2.VideoCapture(settings.video_path)
    capture.set(cv2.CAP_PROP_POS_FRAMES, args.frame)
    ok, image = capture.read()
    if not ok:
        raise SystemExit(f"cannot read frame {args.frame} of {settings.video_path}")
    height, width = image.shape[:2]
    zones = [
        zone for zone in load_zones(settings.zones_file) if zone.camera_id == settings.camera_id
    ]
    for number, zone in enumerate(zones):
        colour = COLOURS[number % len(COLOURS)]
        points = (np.array(zone.polygon) * [width, height]).astype(np.int32)
        cv2.polylines(image, [points], True, colour, 2)
        x, y = points.mean(axis=0).astype(int).tolist()
        cv2.putText(image, zone.id, (x - 40, y), cv2.FONT_HERSHEY_SIMPLEX, 0.6, colour, 2)
    Path(args.output).parent.mkdir(parents=True, exist_ok=True)
    if not cv2.imwrite(args.output, image):
        raise SystemExit(f"cannot write {args.output}")
    print(f"wrote {args.output}")


if __name__ == "__main__":
    main()
