"""config/settings.py — Central configuration for Store Intelligence System."""
from __future__ import annotations
from pathlib import Path
from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class PipelineSettings(BaseSettings):
    video_source: str = Field("0")           # RTSP, file path, or webcam index
    frame_skip: int = Field(2)               # process every Nth frame (saves GPU)
    resize_width: int = Field(640)
    resize_height: int = Field(640)
    yolo_model: str = Field("yolov8s.pt")   # s = 1.5 GB VRAM — safe on 4 GB GTX
    detection_confidence: float = Field(0.40)
    detection_iou: float = Field(0.50)
    target_classes: list[int] = Field([0])   # COCO class 0 = person
    device: str = Field("cuda:0")
    # ByteTrack params
    track_high_thresh: float = Field(0.60)
    track_low_thresh: float = Field(0.10)
    track_new_thresh: float = Field(0.70)
    track_buffer: int = Field(25)
    match_thresh: float = Field(0.80)
    zone_config_path: str = Field("config/zones.yaml")
    # Simulation mode — used when no CCTV file available
    simulation_mode: bool = Field(True)
    sales_data_path: str = Field("data/sales_data.csv")
    # Typical beauty-retail conversion rate (visitors-to-buyers)
    # Used to back-calculate estimated visitors from actual purchase count
    assumed_conversion_rate: float = Field(0.25)


class StreamingSettings(BaseSettings):
    redis_url: str = Field("redis://localhost:6379/0")
    redis_max_connections: int = Field(20)
    stream_events: str = Field("store:stream:events")
    stream_anomalies: str = Field("store:stream:anomalies")
    stream_analytics: str = Field("store:stream:analytics")
    consumer_group: str = Field("api-consumers")
    consumer_name: str = Field("api-worker-1")
    stream_maxlen: int = Field(10_000)
    key_live_metrics: str = Field("store:live:metrics")
    key_funnel: str = Field("store:live:funnel")
    key_zone_counts: str = Field("store:live:zone_counts")
    key_heatmap: str = Field("store:live:heatmap")
    key_session_registry: str = Field("store:sessions")


class DatabaseSettings(BaseSettings):
    database_url: str = Field("sqlite+aiosqlite:///./store_intelligence.db")
    sqlite_wal: bool = Field(True)


class APISettings(BaseSettings):
    host: str = Field("0.0.0.0")
    port: int = Field(8000)
    prefix: str = Field("/api/v1")
    cors_origins: list[str] = Field(["*"])
    ws_ping_interval: int = Field(2)
    metrics_push_interval: float = Field(1.0)


class AnomalySettings(BaseSettings):
    crowd_count_threshold: int = Field(15)
    crowd_window_seconds: int = Field(20)
    loiter_threshold_seconds: int = Field(180)
    loiter_zone_types: list[str] = Field(["entrance", "exit", "restricted"])
    queue_count_threshold: int = Field(5)
    queue_zone_types: list[str] = Field(["checkout"])
    ewma_alpha: float = Field(0.15)
    anomaly_sigma: float = Field(3.0)
    alert_cooldown_seconds: int = Field(60)


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8",
        env_nested_delimiter="__", case_sensitive=False, extra="ignore",
    )
    store_id: str = Field("ST1008")
    store_name: str = Field("Brigade_Bangalore")
    city: str = Field("Bangalore")
    camera_id: str = Field("cam-001")
    log_level: str = Field("INFO")

    pipeline: PipelineSettings = Field(default_factory=PipelineSettings)
    streaming: StreamingSettings = Field(default_factory=StreamingSettings)
    database: DatabaseSettings = Field(default_factory=DatabaseSettings)
    api: APISettings = Field(default_factory=APISettings)
    anomaly: AnomalySettings = Field(default_factory=AnomalySettings)

    base_dir: Path = Field(default_factory=lambda: Path(__file__).parent.parent)


_settings: Settings | None = None

def get_settings() -> Settings:
    global _settings
    if _settings is None:
        _settings = Settings()
    return _settings