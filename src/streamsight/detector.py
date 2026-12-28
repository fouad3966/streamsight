"""YOLO wrapped behind one small method, so the rest of the code never sees Ultralytics."""

from typing import Any

from ultralytics import YOLO  # type: ignore[attr-defined]

from streamsight.events import Box, Detection

PERSON_CLASS = 0  # index of "person" in the COCO classes


def _clip(value: float) -> float:
    return min(max(round(value, 5), 0.0), 1.0)


class YoloDetector:
    def __init__(self, model_path: str, confidence: float) -> None:
        self._model = YOLO(model_path)
        self._confidence = confidence

    def detect(self, image: Any) -> list[Detection]:
        """Detect people in one BGR image (a numpy array from OpenCV)."""
        results: Any = self._model.predict(
            image, classes=[PERSON_CLASS], conf=self._confidence, device="cpu", verbose=False
        )
        result = results[0]
        found = []
        rows = zip(result.boxes.xyxyn.tolist(), result.boxes.conf.tolist(), strict=True)
        for (x1, y1, x2, y2), confidence in rows:
            x1, y1, x2, y2 = _clip(x1), _clip(y1), _clip(x2), _clip(y2)
            if x1 < x2 and y1 < y2:
                found.append(Detection("person", float(confidence), Box(x1, y1, x2, y2)))
        return found
