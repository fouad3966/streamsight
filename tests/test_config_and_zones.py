from pathlib import Path

import pytest

from streamsight.config import Settings
from streamsight.zones import Zone, load_zones

SQUARE = ((0.2, 0.2), (0.6, 0.2), (0.6, 0.6), (0.2, 0.6))
# An L shape: the point (0.7, 0.7) is in its bounding box but not in the polygon.
L_SHAPE = ((0.1, 0.1), (0.9, 0.1), (0.9, 0.4), (0.4, 0.4), (0.4, 0.9), (0.1, 0.9))


def test_settings_come_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STREAMSIGHT_WINDOW_SECONDS", "30")
    monkeypatch.setenv("STREAMSIGHT_CONFIDENCE", "0.5")
    settings = Settings.from_env()
    assert (settings.window_seconds, settings.confidence) == (30, 0.5)
    assert settings.camera_id == "cam-1"


def test_bad_settings_are_refused() -> None:
    with pytest.raises(ValueError):
        Settings(frame_stride=0)


@pytest.mark.parametrize(
    ("polygon", "point", "expected"),
    [
        (SQUARE, (0.4, 0.4), True),
        (SQUARE, (0.1, 0.4), False),
        (SQUARE, (0.7, 0.4), False),
        (SQUARE, (0.4, 0.7), False),
        (L_SHAPE, (0.2, 0.8), True),
        (L_SHAPE, (0.7, 0.7), False),
    ],
)
def test_contains(
    polygon: tuple[tuple[float, float], ...], point: tuple[float, float], expected: bool
) -> None:
    assert Zone("z", "cam-1", 1, polygon).contains(*point) is expected


def test_a_point_on_a_shared_border_is_in_exactly_one_zone() -> None:
    left = Zone("left", "cam-1", 1, ((0, 0), (0.5, 0), (0.5, 1), (0, 1)))
    right = Zone("right", "cam-1", 1, ((0.5, 0), (1, 0), (1, 1), (0.5, 1)))
    assert left.contains(0.5, 0.3) != right.contains(0.5, 0.3)


def test_the_shipped_zone_file_is_valid() -> None:
    zones = load_zones(Path(__file__).parent.parent / "config" / "zones.yaml")
    assert {zone.id for zone in zones} == {"back_walk", "main_path", "junction"}


@pytest.mark.parametrize(
    "text",
    [
        "zones: []",
        "zones: [{id: a, camera_id: c, crowd_threshold: 1, polygon: [[0, 0], [1, 1]]}]",
        "zones: [{id: a, camera_id: c, crowd_threshold: 1, polygon: [[0, 0], [2, 0], [1, 1]]}]",
        "zones: [{id: a, camera_id: c, crowd_threshold: 0, polygon: [[0, 0], [1, 0], [1, 1]]}]",
    ],
)
def test_bad_zone_files_are_refused(tmp_path: Path, text: str) -> None:
    path = tmp_path / "zones.yaml"
    path.write_text(text, encoding="utf-8")
    with pytest.raises(ValueError):
        load_zones(path)
