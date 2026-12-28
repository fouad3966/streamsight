"""Settings, read from environment variables so that every container shares one mechanism."""

import os
from dataclasses import dataclass, fields


@dataclass(frozen=True)
class Settings:
    """Each field can be set with the environment variable STREAMSIGHT_<FIELD NAME>."""

    camera_id: str = "cam-1"
    zones_file: str = "config/zones.yaml"

    video_path: str = "assets/vtest.avi"
    model_path: str = "assets/yolo11n.pt"
    confidence: float = 0.35
    frame_stride: int = 2

    kafka_bootstrap: str = "localhost:9092"
    kafka_topic: str = "detections"

    database_url: str = "postgresql://streamsight:streamsight@localhost:5432/streamsight"
    checkpoint_dir: str = "data/checkpoints"
    window_seconds: int = 10
    watermark_seconds: int = 5
    max_future_seconds: int = 60

    def __post_init__(self) -> None:
        if self.frame_stride < 1:
            raise ValueError("frame_stride must be at least 1")
        if not 0 <= self.confidence <= 1:
            raise ValueError("confidence must be between 0 and 1")
        if self.window_seconds < 1 or self.watermark_seconds < 0:
            raise ValueError("window_seconds must be >= 1 and watermark_seconds >= 0")

    @classmethod
    def from_env(cls) -> "Settings":
        values = {}
        for field in fields(cls):
            raw = os.environ.get(f"STREAMSIGHT_{field.name.upper()}")
            if raw is not None:
                values[field.name] = type(getattr(cls, field.name))(raw)
        return cls(**values)
