"""anomaly/detector.py"""
from __future__ import annotations
import logging
import time
from collections import defaultdict
from config.settings import AnomalySettings
from models.events import (
    AnomalyEvent, CrowdAnomalyEvent, LoiterAnomalyEvent, QueueAnomalyEvent,
    Severity, ZoneRef, EventType,
)

logger = logging.getLogger(__name__)


class AnomalyDetector:
    def __init__(self, cfg: AnomalySettings, store_id: str, camera_id: str):
        self.cfg = cfg; self.store_id = store_id; self.camera_id = camera_id
        self._crowd: dict[str, list] = defaultdict(list)
        self._ewma_mean: dict[str, float] = defaultdict(float)
        self._ewma_var: dict[str, float]  = defaultdict(float)
        self._ewma_n: dict[str, int]      = defaultdict(int)
        self._last: dict[tuple, float]    = {}

    def _cool(self, zone_id, t): return (time.time()-self._last.get((zone_id,t),0))>=self.cfg.alert_cooldown_seconds
    def _mark(self, zone_id, t): self._last[(zone_id,t)]=time.time()
    def _b(self): return {"store_id":self.store_id,"camera_id":self.camera_id}

    def _ewma(self, zid, v):
        α=self.cfg.ewma_alpha; n=self._ewma_n[zid]
        if n==0: self._ewma_mean[zid]=v; self._ewma_var[zid]=0.
        else:
            old=self._ewma_mean[zid]
            self._ewma_mean[zid]=(1-α)*old+α*v
            self._ewma_var[zid]=(1-α)*(self._ewma_var[zid]+α*(v-old)**2)
        self._ewma_n[zid]+=1
        return self._ewma_mean[zid], self._ewma_var[zid]**.5

    def check_crowd(self, zone: ZoneRef, count: int, ts: float):
        win=self._crowd[zone.zone_id]; win.append((ts,count))
        self._crowd[zone.zone_id]=[(t,c) for t,c in win if t>=ts-self.cfg.crowd_window_seconds]
        over=all(c>self.cfg.crowd_count_threshold for _,c in self._crowd[zone.zone_id])
        if over and len(self._crowd[zone.zone_id])>=3 and self._cool(zone.zone_id,"crowd"):
            self._mark(zone.zone_id,"crowd")
            sev=Severity.CRITICAL if count>self.cfg.crowd_count_threshold*1.5 else Severity.HIGH
            return CrowdAnomalyEvent(**self._b(),severity=sev,
                description=f"{zone.zone_name} — {count} people exceed capacity threshold ({self.cfg.crowd_count_threshold}).",
                zone=zone,metric_value=float(count),threshold=float(self.cfg.crowd_count_threshold),
                action="Redirect customers. Deploy additional staff to manage crowd.")
        return None

    def check_loiter(self, zone: ZoneRef, track_id: int, dwell_s: float):
        if zone.zone_type not in self.cfg.loiter_zone_types: return None
        thresh=self.cfg.loiter_threshold_seconds
        key=f"loiter_{track_id}"
        if dwell_s>=thresh and self._cool(zone.zone_id,key):
            self._mark(zone.zone_id,key)
            sev=Severity.HIGH if zone.zone_type=="restricted" else Severity.MEDIUM
            return LoiterAnomalyEvent(**self._b(),severity=sev,
                description=f"Person #{track_id} loitering in {zone.zone_name} for {int(dwell_s)}s (threshold: {thresh}s).",
                zone=zone,track_id=track_id,track_ids=[track_id],
                metric_value=dwell_s,threshold=float(thresh),
                action="Security check." if zone.zone_type=="restricted" else "Check if customer needs assistance.")
        return None

    def check_queue(self, zone: ZoneRef, count: int):
        if zone.zone_type not in self.cfg.queue_zone_types: return None
        thresh=self.cfg.queue_count_threshold
        if count>=thresh and self._cool(zone.zone_id,"queue"):
            self._mark(zone.zone_id,"queue")
            wait=round(count*2.5,1)
            return QueueAnomalyEvent(**self._b(),severity=Severity.HIGH if count>=thresh*1.5 else Severity.MEDIUM,
                description=f"Queue at {zone.zone_name}: {count} people (~{wait} min wait).",
                zone=zone,metric_value=float(count),threshold=float(thresh),est_wait_min=wait,
                action="Open additional checkout lane.")
        return None

    def check_statistical(self, zone: ZoneRef, count: int):
        mean,std=self._ewma(zone.zone_id,count)
        if self._ewma_n[zone.zone_id]<30: return None
        if count>mean+self.cfg.anomaly_sigma*std and self._cool(zone.zone_id,"stat"):
            self._mark(zone.zone_id,"stat")
            return AnomalyEvent(**self._b(),
                event_type=EventType.ANOMALY_CROWD,severity=Severity.LOW,
                description=f"Unusual activity in {zone.zone_name}: count={count}, baseline={mean:.1f}±{std:.1f}.",
                zone=zone,metric_value=float(count),threshold=round(mean+self.cfg.anomaly_sigma*std,2),
                action="Monitor closely.")
        return None