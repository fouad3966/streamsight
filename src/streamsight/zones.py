"""Zones: loading them from YAML and deciding whether a point is inside one."""

from dataclasses import dataclass
from pathlib import Path

import yaml

Point = tuple[float, float]


@dataclass(frozen=True)
class Zone:
    id: str
    camera_id: str
    crowd_threshold: float
    polygon: tuple[Point, ...]

    def __post_init__(self) -> None:
        if len(self.polygon) < 3:
            raise ValueError(f"zone {self.id}: a polygon needs at least 3 points")
        if any(not (0 <= x <= 1 and 0 <= y <= 1) for x, y in self.polygon):
            raise ValueError(f"zone {self.id}: coordinates must be between 0 and 1")
        if self.crowd_threshold <= 0:
            raise ValueError(f"zone {self.id}: crowd_threshold must be positive")

    def edges(self) -> list[tuple[Point, Point]]:
        return list(zip(self.polygon, self.polygon[1:] + self.polygon[:1], strict=True))

    def contains(self, x: float, y: float) -> bool:
        """Ray casting: count how many edges a ray going left from the point crosses.

        An odd number means inside. Spark runs the same rule as a column expression
        (transforms.zone_contains); a test checks that both always agree.
        """
        inside = False
        for (x1, y1), (x2, y2) in self.edges():
            if (y1 > y) != (y2 > y) and x > x1 + (y - y1) * (x2 - x1) / (y2 - y1):
                inside = not inside
        return inside


def load_zones(path: str | Path) -> list[Zone]:
    data = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    zones = [
        Zone(
            id=str(item["id"]),
            camera_id=str(item["camera_id"]),
            crowd_threshold=float(item["crowd_threshold"]),
            polygon=tuple((float(x), float(y)) for x, y in item["polygon"]),
        )
        for item in (data or {}).get("zones", [])
    ]
    if not zones:
        raise ValueError(f"{path}: no zones defined")
    keys = [(zone.camera_id, zone.id) for zone in zones]
    if len(set(keys)) != len(keys):
        raise ValueError(f"{path}: zone ids must be unique per camera")
    return zones
