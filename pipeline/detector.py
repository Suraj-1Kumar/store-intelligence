"""
pipeline/detector.py — YOLOv8s + ByteTrack live detection pipeline.

Used when a real CCTV/video file is provided.
Falls back to DataDrivenSimulator when simulation_mode=True.
"""
from __future__ import annotations
import asyncio
import logging
import time

import cv2
import numpy as np

from config.settings import Settings
from models.events import (
    BBox, ZoneRef, LiveMetrics, LiveFunnel, FunnelStage,
    TrackStartEvent, TrackUpdateEvent, TrackEndEvent,
    ZoneEnterEvent, ZoneExitEvent, StoreEnterEvent, StoreExitEvent,
)
from pipeline.tracker import ByteTracker, HeatmapAccumulator
from pipeline.zone_manager import ZoneManager

logger = logging.getLogger(__name__)

# Staff identification heuristic: tracks that are present for >4 hours
# or appear immediately when the store opens are likely staff.
STAFF_MIN_CONSECUTIVE_FRAMES = 200


class DetectionPipeline:
    def __init__(self, settings: Settings, event_queue: asyncio.Queue):
        self.cfg = settings; self.pcfg = settings.pipeline
        self.q = event_queue
        self.store_id = settings.store_id; self.camera_id = settings.camera_id
        self.tracker  = ByteTracker(
            high=self.pcfg.track_high_thresh, low=self.pcfg.track_low_thresh,
            new=self.pcfg.track_new_thresh, match=self.pcfg.match_thresh,
            max_age=self.pcfg.track_buffer,
        )
        self.zones   = ZoneManager(self.pcfg.zone_config_path)
        self.heatmap = HeatmapAccumulator(32, 32, self.pcfg.resize_width, self.pcfg.resize_height)
        self.metrics = LiveMetrics(store_id=self.store_id, store_name=settings.store_name, mode="live")
        self.funnel  = LiveFunnel(store_id=self.store_id)
        self._active: dict[int, dict] = {}
        self._completed: list[dict] = []
        self._frame_no = 0
        self._fps_buf: list[float] = []
        self._model = None

    def _load_model(self):
        from ultralytics import YOLO
        logger.info("Loading %s on %s …", self.pcfg.yolo_model, self.pcfg.device)
        self._model = YOLO(self.pcfg.yolo_model)
        dummy = np.zeros((self.pcfg.resize_height, self.pcfg.resize_width, 3), np.uint8)
        self._model(dummy, device=self.pcfg.device, verbose=False)
        logger.info("Model ready.")

    def _detect(self, frame) -> np.ndarray:
        res = self._model(frame, device=self.pcfg.device,
                          conf=self.pcfg.detection_confidence,
                          iou=self.pcfg.detection_iou,
                          classes=self.pcfg.target_classes, verbose=False)
        boxes = res[0].boxes
        if boxes is None or len(boxes) == 0:
            return np.empty((0, 5), np.float32)
        xyxy  = boxes.xyxy.cpu().numpy()
        confs = boxes.conf.cpu().numpy().reshape(-1, 1)
        return np.hstack([xyxy, confs]).astype(np.float32)

    def _is_staff(self, track_id: int, hit_streak: int) -> bool:
        """Heuristic: long-running tracks at store open = staff."""
        return hit_streak > STAFF_MIN_CONSECUTIVE_FRAMES

    async def _emit(self, event): await self.q.put(event)

    def _b(self): return {"store_id": self.store_id, "camera_id": self.camera_id,
                           "frame_no": self._frame_no}

    def _update_funnel(self):
        completed = self._completed
        if not completed: return
        n = len(completed)
        engaged  = sum(1 for s in completed if len(s["zones_visited"]) > 2)
        checkout = sum(1 for s in completed if s["reached_checkout"])
        bought   = sum(1 for s in completed if s["converted"])
        entered  = n + len(self._active)
        self.funnel = LiveFunnel(
            store_id=self.store_id, window_label="today",
            conversion_rate=round(bought/max(entered,1), 4),
            avg_dwell_all_s=round(sum(s["total_dwell_s"] for s in completed)/max(n,1), 1),
            stages=[
                FunnelStage(label="Entered store",       count=entered,  pct_of_entered=1.0),
                FunnelStage(label="Browsed product zone",count=engaged,  pct_of_entered=round(engaged/max(entered,1),4)),
                FunnelStage(label="Reached checkout",    count=checkout, pct_of_entered=round(checkout/max(entered,1),4)),
                FunnelStage(label="Made a purchase",     count=bought,   pct_of_entered=round(bought/max(entered,1),4)),
            ],
        )

    async def run(self):
        self._load_model()
        src = self.pcfg.video_source
        cap = cv2.VideoCapture(int(src) if src.isdigit() else src)
        if not cap.isOpened():
            raise RuntimeError(f"Cannot open video: {src}")
        skip = self.pcfg.frame_skip; fi = 0
        try:
            while True:
                ret, frame = cap.read()
                if not ret:
                    cap.set(cv2.CAP_PROP_POS_FRAMES, 0); continue
                fi += 1
                if fi % skip != 0: continue
                t0 = time.perf_counter(); self._frame_no += 1; ts = time.time()
                frame_r = cv2.resize(frame, (self.pcfg.resize_width, self.pcfg.resize_height))
                dets    = self._detect(frame_r)
                tracks  = self.tracker.update(dets)
                current_ids = set()
                for trk in tracks:
                    current_ids.add(trk.track_id)
                    cx, cy = trk.cx, trk.cy
                    self.heatmap.add(cx, cy)
                    is_staff = self._is_staff(trk.track_id, trk.hit_streak)
                    if trk.track_id not in self._active:
                        self._active[trk.track_id] = {
                            "entered_at": ts, "zones_visited": [],
                            "reached_checkout": False, "converted": False,
                            "is_staff": is_staff, "total_dwell_s": 0.0,
                        }
                        self.metrics.entries_today += 1
                        self.metrics.total_in_store += 1
                        await self._emit(StoreEnterEvent(**self._b(), track_id=trk.track_id,
                            total_in_store=self.metrics.total_in_store, is_staff=is_staff))
                        await self._emit(TrackStartEvent(**self._b(), track_id=trk.track_id,
                            bbox=BBox(x1=float(trk.bbox[0]),y1=float(trk.bbox[1]),
                                      x2=float(trk.bbox[2]),y2=float(trk.bbox[3]),conf=trk.score),
                            is_staff=is_staff))
                    entered_z, exited_z, current_z = self.zones.update(trk.track_id, cx, cy, ts)
                    sess = self._active[trk.track_id]
                    for z in entered_z:
                        if z.id not in sess["zones_visited"]: sess["zones_visited"].append(z.id)
                        if z.zone_type == "checkout": sess["reached_checkout"] = True
                        await self._emit(ZoneEnterEvent(**self._b(), track_id=trk.track_id,
                            zone=ZoneRef(zone_id=z.id,zone_name=z.name,zone_type=z.zone_type),
                            bbox=BBox(x1=float(trk.bbox[0]),y1=float(trk.bbox[1]),
                                      x2=float(trk.bbox[2]),y2=float(trk.bbox[3]),conf=trk.score),
                            occupancy=z.count))
                    for z in exited_z:
                        await self._emit(ZoneExitEvent(**self._b(), track_id=trk.track_id,
                            zone=ZoneRef(zone_id=z.id,zone_name=z.name,zone_type=z.zone_type),
                            dwell_s=z.dwell(trk.track_id, ts), occupancy=z.count))
                    await self._emit(TrackUpdateEvent(**self._b(), track_id=trk.track_id,
                        bbox=BBox(x1=float(trk.bbox[0]),y1=float(trk.bbox[1]),
                                  x2=float(trk.bbox[2]),y2=float(trk.bbox[3]),conf=trk.score),
                        speed_px_s=trk.speed_px_s, direction_deg=trk.direction_deg,
                        zones=[ZoneRef(zone_id=z.id,zone_name=z.name,zone_type=z.zone_type) for z in current_z],
                        dwell_s=ts-sess["entered_at"]))
                for tid in set(self._active)-current_ids:
                    sess = self._active.pop(tid)
                    dwell = ts - sess["entered_at"]; sess["total_dwell_s"] = dwell
                    self.zones.remove(tid, ts)
                    self.metrics.total_in_store = max(0, self.metrics.total_in_store-1)
                    self._completed.append(sess)
                    await self._emit(TrackEndEvent(**self._b(), track_id=tid,
                        bbox=BBox(x1=0,y1=0,x2=0,y2=0), total_dwell_s=dwell,
                        zones_visited=sess["zones_visited"],
                        reached_checkout=sess["reached_checkout"]))
                elapsed = time.perf_counter()-t0
                self._fps_buf.append(1.0/max(elapsed,0.001))
                if len(self._fps_buf)>30: self._fps_buf.pop(0)
                self.metrics.fps = round(sum(self._fps_buf)/len(self._fps_buf), 1)
                self.metrics.active_tracks = len(tracks)
                snap = self.zones.snapshot(ts)
                self.metrics.zone_counts    = {k:v["count"] for k,v in snap.items()}
                self.metrics.zone_avg_dwell = {k:v["avg_dwell_s"] for k,v in snap.items()}
                self.metrics.heatmap = self.heatmap.flat()
                self._update_funnel()
                await asyncio.sleep(0)
        finally:
            cap.release()