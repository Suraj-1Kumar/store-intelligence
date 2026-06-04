"""models/events.py — Canonical event schema for Store Intelligence System."""
from __future__ import annotations
import uuid
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Optional
from pydantic import BaseModel, Field


class EventType(str, Enum):
    TRACK_START   = "track.start"
    TRACK_UPDATE  = "track.update"
    TRACK_END     = "track.end"
    ZONE_ENTER    = "zone.enter"
    ZONE_EXIT     = "zone.exit"
    ZONE_DWELL    = "zone.dwell"
    STORE_ENTER   = "store.enter"
    STORE_EXIT    = "store.exit"
    PURCHASE      = "purchase"          # from POS integration
    ANOMALY_CROWD    = "anomaly.crowd"
    ANOMALY_LOITER   = "anomaly.loiter"
    ANOMALY_QUEUE    = "anomaly.queue"
    ANOMALY_RESTRICTED = "anomaly.restricted"
    ANALYTICS_SNAPSHOT = "analytics.snapshot"


class Severity(str, Enum):
    LOW      = "low"
    MEDIUM   = "medium"
    HIGH     = "high"
    CRITICAL = "critical"


class BBox(BaseModel):
    x1: float; y1: float; x2: float; y2: float
    conf: float = 0.0

    @property
    def cx(self) -> float: return (self.x1 + self.x2) / 2
    @property
    def cy(self) -> float: return (self.y1 + self.y2) / 2
    @property
    def area(self) -> float: return (self.x2 - self.x1) * (self.y2 - self.y1)


class ZoneRef(BaseModel):
    zone_id: str
    zone_name: str
    zone_type: str


class BaseEvent(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    event_version: str = "1.0"
    event_type: EventType
    store_id: str
    camera_id: str
    ts: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    frame_no: int = 0

    def to_redis_dict(self) -> dict[str, str]:
        return {"payload": self.model_dump_json()}


# ── Track events ──────────────────────────────────────────────────────────────

class TrackEvent(BaseEvent):
    track_id: int
    bbox: BBox
    speed_px_s: float = 0.0
    direction_deg: float = 0.0
    zones: list[ZoneRef] = Field(default_factory=list)
    is_staff: bool = False             # True if identified as staff member


class TrackStartEvent(TrackEvent):
    event_type: EventType = EventType.TRACK_START
    entry_zone: Optional[ZoneRef] = None


class TrackUpdateEvent(TrackEvent):
    event_type: EventType = EventType.TRACK_UPDATE
    dwell_s: float = 0.0


class TrackEndEvent(TrackEvent):
    event_type: EventType = EventType.TRACK_END
    total_dwell_s: float = 0.0
    zones_visited: list[str] = Field(default_factory=list)
    exit_zone: Optional[ZoneRef] = None
    reached_checkout: bool = False
    converted: bool = False            # True if POS transaction linked


# ── Zone events ───────────────────────────────────────────────────────────────

class ZoneEnterEvent(BaseEvent):
    event_type: EventType = EventType.ZONE_ENTER
    track_id: int
    zone: ZoneRef
    bbox: BBox
    occupancy: int = 0


class ZoneExitEvent(BaseEvent):
    event_type: EventType = EventType.ZONE_EXIT
    track_id: int
    zone: ZoneRef
    dwell_s: float = 0.0
    occupancy: int = 0


class ZoneDwellEvent(BaseEvent):
    event_type: EventType = EventType.ZONE_DWELL
    track_id: int
    zone: ZoneRef
    dwell_s: float = 0.0


# ── Store-level events ────────────────────────────────────────────────────────

class StoreEnterEvent(BaseEvent):
    event_type: EventType = EventType.STORE_ENTER
    track_id: int
    total_in_store: int = 0
    is_staff: bool = False


class StoreExitEvent(BaseEvent):
    event_type: EventType = EventType.STORE_EXIT
    track_id: int
    total_dwell_s: float = 0.0
    zones_visited: list[str] = Field(default_factory=list)
    reached_checkout: bool = False
    converted: bool = False
    total_in_store: int = 0


class PurchaseEvent(BaseEvent):
    """Fired when POS data is linked to a track session."""
    event_type: EventType = EventType.PURCHASE
    track_id: Optional[int] = None
    order_id: str = ""
    customer_id: str = ""
    gmv: float = 0.0
    nmv: float = 0.0
    items: int = 0
    department: str = ""
    salesperson: str = ""


# ── Anomaly events ────────────────────────────────────────────────────────────

class AnomalyEvent(BaseEvent):
    severity: Severity
    description: str
    zone: Optional[ZoneRef] = None
    track_ids: list[int] = Field(default_factory=list)
    metric_value: float = 0.0
    threshold: float = 0.0
    action: str = ""
    acknowledged: bool = False


class CrowdAnomalyEvent(AnomalyEvent):
    event_type: EventType = EventType.ANOMALY_CROWD


class LoiterAnomalyEvent(AnomalyEvent):
    event_type: EventType = EventType.ANOMALY_LOITER
    track_id: int = 0


class QueueAnomalyEvent(AnomalyEvent):
    event_type: EventType = EventType.ANOMALY_QUEUE
    est_wait_min: float = 0.0


# ── Live metrics (Redis-cached, served via WebSocket) ─────────────────────────

class FunnelStage(BaseModel):
    label: str
    count: int
    pct_of_entered: float = 0.0


class LiveFunnel(BaseModel):
    """Store conversion funnel — updated every 30 s."""
    ts: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    store_id: str = "ST1008"
    window_label: str = "today"
    stages: list[FunnelStage] = Field(default_factory=list)
    conversion_rate: float = 0.0          # purchasers / store_entered
    avg_dwell_all_s: float = 0.0
    avg_dwell_converted_s: float = 0.0


class LiveMetrics(BaseModel):
    ts: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    store_id: str = "ST1008"
    store_name: str = "Brigade_Bangalore"

    # Traffic counters
    total_in_store: int = 0
    entries_today: int = 0
    exits_today: int = 0
    entries_last_hour: int = 0
    unique_visitors_today: int = 0

    # Dwell
    avg_dwell_s: float = 0.0
    median_dwell_s: float = 0.0

    # Conversion
    transactions_today: int = 0
    conversion_rate: float = 0.0
    gmv_today: float = 0.0
    nmv_today: float = 0.0

    # System
    active_tracks: int = 0
    fps: float = 0.0
    mode: str = "simulation"       # "live" | "simulation"

    # Zones
    zone_counts: dict[str, int] = Field(default_factory=dict)
    zone_avg_dwell: dict[str, float] = Field(default_factory=dict)

    # Heatmap: 32×32 = 1024 ints
    heatmap: list[int] = Field(default_factory=lambda: [0] * 1024)

    # Anomalies
    active_anomaly_count: int = 0
    active_anomalies: list[dict[str, Any]] = Field(default_factory=list)

    # Staff
    staff_on_floor: int = 0
    salesperson_activity: dict[str, int] = Field(default_factory=dict)